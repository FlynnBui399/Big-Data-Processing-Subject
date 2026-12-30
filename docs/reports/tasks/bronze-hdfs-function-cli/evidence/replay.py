"""Kiểm chứng các lệnh Bronze → Gold trên cụm Docker thử đã dựng."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import pandas as pd


EVIDENCE = Path(__file__).resolve().parent
PROJECT = (EVIDENCE / "docker-project.txt").read_text(encoding="ascii").strip()
MASTER = PROJECT + "-master"
BATCH = "20261222T212424_4fff9eb8"
BRONZE = f"hdfs:///lakehouse/bronze/ship_schedule/{BATCH}"
OUT = "hdfs:///lakehouse/cli-demo"
EXEC = ["docker", "exec", "-u", "hadoopdinhkhuong", "-w", "/workspace", MASTER]


def run(label, command):
    print(f"{label}: start", flush=True)
    result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=420)
    (EVIDENCE / f"{label}.log").write_text(result.stdout + result.stderr, encoding="utf-8")
    print(f"{label}: exit {result.returncode}", flush=True)
    if result.returncode:
        print((result.stdout + result.stderr)[-5000:], flush=True)
        raise SystemExit(result.returncode)
    return result.stdout


def ready():
    for _ in range(30):
        result = subprocess.run([*EXEC, "bash", "-c", 'hdfs dfsadmin -report && yarn node -list'],
                                capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=35)
        if "Live datanodes (2)" in result.stdout and result.stdout.count("RUNNING") >= 2:
            (EVIDENCE / "cluster-ready.log").write_text(result.stdout + result.stderr, encoding="utf-8")
            return
        time.sleep(5)
    raise SystemExit("Cụm thử chưa có đủ hai worker")


def cli(label, *args):
    return run(label, [*EXEC, "python3", "-m", "pipeline", *args])


def main():
    ready()
    cli("bronze-prefix", "command_prefix", "--input", "dfs", "--output", "/tmp/cli-prefix.json")
    cli("bronze-publish", "publish", "--input", f"ingestion/staging/{BATCH}", "--output", "/tmp/cli-bronze.json")
    cli("bronze-hdfs", "hdfs", "--input", "/tmp/cli-prefix.json", "--output", "/tmp/cli-list.json",
        "--", "-ls", BRONZE)
    listing = json.loads(run("bronze-listed-files", [*EXEC, "cat", "/tmp/cli-list.json"]))
    assert listing["returncode"] == 0 and all(f"{name}.csv" in listing["stdout"] for name in (
        "tau_den", "tau_roi", "tau_di_chuyen"))
    cli("bronze-check", "check_remote", "--input", "/tmp/cli-bronze.json",
        "--arg", f"folder=ingestion/staging/{BATCH}", "--output", "/tmp/cli-checked.json")
    assert json.loads(run("bronze-receipt", [*EXEC, "cat", "/tmp/cli-checked.json"]))["ok"]

    cli("silver-parquet", "build_silver_dataframe", "--input", BRONZE, "--output", f"{OUT}/silver.parquet")
    cli("gold-traffic", "build_traffic_hourly_route", "--input", f"{OUT}/silver.parquet",
        "--output", f"{OUT}/traffic.parquet")
    run("copy-hdfs-output", [*EXEC, "hdfs", "dfs", "-get", f"{OUT}/traffic.parquet", "/tmp/cli-traffic"])
    with tempfile.TemporaryDirectory() as work:
        target = Path(work) / "traffic.parquet"
        run("copy-host-output", ["docker", "cp", f"{MASTER}:/tmp/cli-traffic", str(target)])
        traffic = pd.read_parquet(target)
        assert (len(traffic), int(traffic.event_count.sum())) == (75944, 115636)
        assert traffic.source_silver_version.isna().all()
    print("Verified Bronze → Silver Parquet → Gold Parquet: 75944 groups, 115636 ship events", flush=True)


if __name__ == "__main__":
    main()
