"""Download the frozen 507-day inputs into repo-local staging."""
import argparse
import time
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion import notices, weather
from ingestion.context import COLLECTED, STAGE, NOTICES, collected_paths, digest, reference_hashes, validate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discover", action="store_true", help="Only scan listings for review")
    args = parser.parse_args()
    hashes = reference_hashes()
    for name in (NOTICES, "weather/locations.csv"):
        if digest(STAGE / name) != hashes[name]:
            raise ValueError(f"Changed reference data: {name}")
    COLLECTED.mkdir(parents=True, exist_ok=True)
    index = COLLECTED / "SHA256SUMS.txt"
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=Retry(
            total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504))))

        def fetch(url, form=None):
            time.sleep(0.7)
            response = session.request("POST" if form else "GET", url, data=form, timeout=(10, 60))
            response.raise_for_status()
            return response.content

        if args.discover:
            notices.discover(COLLECTED, fetch)
            return
        index.unlink(missing_ok=True)
        weather.collect(COLLECTED, fetch)
        notices.collect(COLLECTED, fetch)
    paths = collected_paths()
    lines = [f"{digest(COLLECTED / name)}  {name}\n" for name in paths]
    index.write_text("".join(lines), encoding="utf-8", newline="\n")
    try:
        validate(COLLECTED, full=True)
    except Exception:
        index.unlink()
        raise
    print(f"Ready: {COLLECTED}")


if __name__ == "__main__":
    main()
