"""Thu thập lịch tàu, kiểm tra ba CSV và tùy chọn nạp lên HDFS Bronze."""

import argparse
import re
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

# Khi bấm Run ở main.py, Python cần biết thư mục gốc để tìm các mô-đun ingestion.
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion.crawler import collect
from ingestion.export import VIETNAM_TIME, create_batch, export_batch
from ingestion.hdfs import DEFAULT_ROOT, publish
from ingestion.validation import PROPOSAL_STATS, inspect_batch

STAGING = Path(__file__).resolve().parent / "staging"


def run(args):
    """Điều phối một đợt tải mới hoặc tiếp tục đợt cũ."""
    # 1. Mỗi lần tải mới có một mã đợt. --resume dùng lại mã đã có.
    staging = args.output_dir.resolve()
    if args.resume:
        work = staging / ".pending" / args.resume
    else:
        work = create_batch(args.start, args.end, staging)

    folder = staging / work.name
    if folder.is_dir():
        # Đợt đã hoàn tất. Đọc lại dữ liệu trên máy, không truy cập website.
        manifest, quality = inspect_batch(folder)
    else:
        if not (work / "batch.json").is_file():
            raise ValueError(f"Không tìm thấy đợt {work.name} trong {staging}.")

        # 2. Lấy ba bảng mỗi ngày. Bỏ qua ngày đã lưu nếu lần trước bị ngắt.
        collect(work)

        # 3. Xuất CSV, ghi nhật ký và kiểm tra lại trước khi công bố cả đợt.
        manifest, quality = export_batch(work, folder)

    # 4. Luôn in kết quả. Chỉ nạp lên Bronze khi người chạy chọn --hdfs.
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
        print_proposal_comparison(manifest, total)

    warnings = manifest["warnings"]
    print(
        f"{warnings.get('missing_fields', 0)} dòng có ô trống, "
        f"{warnings.get('invalid_time', 0)} giờ sai định dạng."
    )
    if quality["blanks"]:
        columns = [f"{column} {count}" for column, count in quality["blanks"].most_common()]
        print("Ô trống theo cột | " + " | ".join(columns))
    print(
        f"{warnings.get('duplicate_of_stt', 0)} dòng trùng khóa | "
        f"{quality['exact']} giống toàn bộ cột nguồn trừ STT | "
        f"{quality['same_key']} khác nội dung | {quality['no_call_sign']} thiếu hô hiệu"
    )
    print("Chi tiết từng dòng trong _audit.jsonl", flush=True)


def print_proposal_comparison(manifest, total):
    """Mốc tính trong proposal chỉ để tham khảo. Chênh lệch không làm mất dòng gốc."""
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
