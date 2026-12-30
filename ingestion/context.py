"""Validate the frozen 507-day archive before publishing either input."""
import argparse
import csv
import hashlib
from datetime import datetime, timedelta
import math
from pathlib import Path
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]
STAGE = ROOT / "Dataset/context"
COLLECTED = ROOT / "ingestion/staging/context"
BRONZE = "/lakehouse/bronze/context"
INDEX_HASH = "c66fb0139824bbc34d4efcd6bce1c8743d235b2ff98bd865c1f1aae260bda1d2"
WEATHER = "weather/weather_hourly.csv"
NOTICES = "maritime_notices/manifest.csv"
LOCATIONS = {"VUNG_TAU", "NHA_BE", "SOAI_RAP", "CAI_MEP"}
START = datetime(2025, 8, 1)
END = START + timedelta(days=507)


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def reference_hashes():
    index = STAGE / "SHA256SUMS.txt"
    if digest(index) != INDEX_HASH:
        raise ValueError("Unexpected source checksum index")
    return dict(line.split("  ", 1)[::-1] for line in index.read_text(encoding="utf-8").splitlines())


def collected_paths():
    paths = [WEATHER, NOTICES, "weather/locations.csv"]
    paths.extend(f"weather/{loc}.json" for loc in sorted(LOCATIONS))
    for row in rows(STAGE / NOTICES):
        pdf = Path(row["local_path"])
        paths.extend(["maritime_notices/" + pdf.as_posix(), f"maritime_notices/text/{pdf.stem}.json"])
    return sorted(paths)


def validate(folder, full=False):
    hashes = reference_hashes()
    index = folder / "SHA256SUMS.txt"
    if full and digest(index) != INDEX_HASH:
        # API timing fields and download timestamps change on each fresh collection.
        expected = collected_paths()
        actual = [f"{digest(folder / name)}  {name}" for name in expected]
        if index.read_text(encoding="utf-8").splitlines() != actual:
            raise ValueError("Incomplete or corrupted collection")
        paths = [name for name in expected if name in (WEATHER, NOTICES) or name.endswith(".pdf")]
    else:
        if digest(index) != INDEX_HASH:
            raise ValueError("Unexpected checksum index")
        paths = list(hashes) if full else [WEATHER, NOTICES, "weather/locations.csv"]
    for name in paths:
        if digest(folder / name) != hashes[name]:
            raise ValueError(f"Checksum mismatch: {name}")

    seen = set()
    for row in rows(folder / WEATHER):
        loc = row.pop("location_id")
        hour = datetime.fromisoformat(row.pop("hour_vn"))
        if (loc not in LOCATIONS or not START <= hour < END or hour.minute or hour.second
                or (loc, hour) in seen or len(row) != 8 or not all(math.isfinite(float(x)) for x in row.values())):
            raise ValueError(f"Invalid weather: {loc}, {hour}")
        seen.add((loc, hour))
    if len(seen) != 48672:
        raise ValueError("Incomplete weather coverage")

    docs = set()
    for row in rows(folder / NOTICES):
        name = "maritime_notices/" + row["local_path"]
        if (row["sha256"] != hashes[name] or not START <= datetime.fromisoformat(row["issued_date"]) < END
                or (full and (folder / name).stat().st_size != int(row["bytes"]))):
            raise ValueError(name)
        docs.add(row["document_id"])
    if len(docs) != 100:
        raise ValueError("Incomplete notice inventory")
    print(f"Validated {len(seen)} hours x locations, {len(docs)} notices, full archive={full}")


def publish_files(source, paths, root=BRONZE):
    for parent in sorted({Path(name).parent for name in paths}):
        target = f"{root}/{parent.as_posix()}"
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", target], check=True)
        files = [str(source / name) for name in paths if Path(name).parent == parent]
        subprocess.run(["hdfs", "dfs", "-put", "-f", *files, target], check=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path, nargs="?", default=STAGE)
    parser.add_argument("--hdfs", action="store_true")
    args = parser.parse_args()
    full = args.source.resolve() != STAGE.resolve()
    validate(args.source, full)
    if full and not args.hdfs and digest(args.source / "SHA256SUMS.txt") == INDEX_HASH:
        for name in (WEATHER, NOTICES, "SHA256SUMS.txt", "README.md", "weather/locations.csv"):
            (STAGE / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(args.source / name, STAGE / name)
    if args.hdfs:
        paths = [WEATHER, NOTICES, "SHA256SUMS.txt", "README.md", "weather/locations.csv"]
        if full:
            paths = [line.split("  ", 1)[1] for line in (args.source / "SHA256SUMS.txt").read_text().splitlines()]
            paths.append("SHA256SUMS.txt")
        publish_files(args.source, paths)


if __name__ == "__main__":
    main()
