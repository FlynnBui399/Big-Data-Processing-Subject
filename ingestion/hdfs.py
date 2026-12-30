"""Nạp một đợt đã kiểm tra bằng HDFS CLI, chỉ công bố sau khi đọc lại thành công."""

import argparse
import json
import re
import shutil
import subprocess
import sys
from functools import cache
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from ingestion.validation import verify_batch

DEFAULT_ROOT = "/lakehouse/bronze/ship_schedule"


@cache
def command_prefix(command):
    executable = shutil.which("hdfs")
    if not executable:
        raise RuntimeError("Cần thêm thư mục bin của Hadoop vào PATH để chạy hdfs.")
    if not executable.lower().endswith((".cmd", ".bat")):
        return [executable, command]

    # Một số hdfs.cmd trả mã 0 cả khi -test thất bại. Gọi chính lớp CLI
    # của Hadoop để Python nhận đúng mã thoát từ Java trên Windows.
    classpath = subprocess.check_output(
        [executable, "classpath"], timeout=30, encoding="utf-8"
    ).strip()
    classes = {
        "dfs": "org.apache.hadoop.fs.FsShell",
        "getconf": "org.apache.hadoop.hdfs.tools.GetConf",
    }
    return ["java", "-cp", classpath, classes[command]]


def hdfs(command, *args, cwd=None, check=True):
    result = subprocess.run(
        [*command_prefix(command), *args], cwd=cwd, capture_output=True, timeout=180,
        encoding="utf-8", errors="replace",
    )
    if check and result.returncode:
        message = result.stderr.strip() or result.stdout.strip()
        raise RuntimeError(f"hdfs {command} {' '.join(args)} — {message[-1200:]}")
    return result


def check_remote(remote, expected):
    # Đọc lại đúng đợt vừa nạp, đối chiếu manifest và SHA-256 của từng tệp.
    with TemporaryDirectory() as scratch:
        hdfs("dfs", "-get", remote, ".", cwd=scratch)
        downloaded = Path(scratch) / expected["batch_id"]
        if verify_batch(downloaded) != expected:
            raise ValueError(f"Đợt trên HDFS khác nội dung cục bộ tại {remote}.")


def publish(folder, root):
    """Nạp thêm một đợt mới hoặc đối chiếu đợt cùng mã đã có trên HDFS."""
    # Xác nhận đích là HDFS để tránh ghi nhầm vào ổ đĩa cục bộ.
    root = root.rstrip("/")
    if not re.fullmatch(r"/[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", root):
        raise ValueError("Đường dẫn HDFS phải có dạng /lakehouse/bronze/ship_schedule.")
    filesystem = hdfs("getconf", "-confKey", "fs.defaultFS").stdout.strip()
    if not filesystem.startswith("hdfs://"):
        raise ValueError(f"Kiểm tra fs.defaultFS trong core-site.xml, hiện là {filesystem!r}.")

    expected = verify_batch(folder)
    destination = f"{root}/{folder.name}"
    probe = hdfs("dfs", "-test", "-e", destination, check=False)
    if probe.returncode == 0:
        # Chạy lại cùng batch_id chỉ kiểm tra bản đã có, không ghi đè dữ liệu Bronze.
        check_remote(destination, expected)
        print(f"Đã kiểm tra lại đợt hiện có trên HDFS {destination}")
        return
    if probe.returncode != 1:
        raise RuntimeError(f"Không kiểm tra được {destination} — {probe.stderr[-1000:]}")

    # Đường dẫn tạm riêng cho từng lần thử. Lệnh mv vào thư mục cha giữ tên batch.
    pending = f"{root}/.upload_{uuid4().hex}"
    hdfs("dfs", "-mkdir", "-p", pending)
    try:
        batch_path = f"{pending}/{folder.name}"
        # -put tải lên, -get trong check_remote đọc lại, cuối cùng -mv công bố cả đợt.
        hdfs("dfs", "-put", folder.name, pending, cwd=folder.parent)
        check_remote(batch_path, expected)
        # Nếu một tiến trình khác vừa công bố cùng mã đợt, chỉ chấp nhận dữ liệu khớp.
        moved = hdfs("dfs", "-mv", batch_path, root, check=False)
        if moved.returncode:
            if hdfs("dfs", "-test", "-e", destination, check=False).returncode:
                raise RuntimeError(f"Không công bố được {destination} — {moved.stderr[-1000:]}")
            check_remote(destination, expected)
    finally:
        hdfs("dfs", "-rm", "-r", "-skipTrash", pending, check=False)
    print(f"Đã kiểm tra và nạp Bronze {filesystem.rstrip('/')}{destination}")


def main():
    parser = argparse.ArgumentParser(description="Chạy một thao tác HDFS từ terminal.")
    parser.add_argument("function", choices=("command_prefix",))
    parser.add_argument("command", choices=("dfs", "getconf"))
    parser.add_argument("--output", type=Path, help="Tệp JSON đầu ra. Mặc định in ra terminal.")
    args = parser.parse_args()
    try:
        result = json.dumps(command_prefix(args.command), ensure_ascii=False) + "\n"
        if args.output is None:
            print(result, end="")
        else:
            args.output.write_text(result, encoding="utf-8")
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8")
    main()
