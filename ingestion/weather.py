"""Collect hourly Open-Meteo ECMWF IFS values at the four reference points."""
import csv
from datetime import datetime, timedelta, timezone
import json
import math
from urllib.parse import urlencode

from ingestion.context import STAGE, START, END, WEATHER, digest, rows

FIELDS = ("temperature_2m", "relative_humidity_2m", "precipitation", "pressure_msl",
          "cloud_cover", "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m")
ZONE = "Asia/Ho_Chi_Minh"


def query(site):
    params = dict(latitude=site["request_lat"], longitude=site["request_lon"],
                  start_date=START.date(), end_date=(END - timedelta(days=1)).date(),
                  hourly=",".join(FIELDS), timezone=ZONE, models="ecmwf_ifs",
                  cell_selection="nearest", wind_speed_unit="kmh")
    return "https://archive-api.open-meteo.com/v1/archive?" + urlencode(params)


def observations(data, site):
    if data["utc_offset_seconds"] != 25200 or data["timezone"] != ZONE:
        raise ValueError("Unexpected Open-Meteo timezone")
    hourly = data["hourly"]
    count = (END - START).days * 24
    if any(len(hourly[k]) != count for k in ("time", *FIELDS)):
        raise ValueError("Incomplete weather series")
    for i, timestamp in enumerate(hourly["time"]):
        hour = START + timedelta(hours=i)
        if timestamp != hour.isoformat(timespec="minutes"):
            raise ValueError(f"Unexpected weather hour {timestamp}")
        values = [hourly[field][i] for field in FIELDS]
        if not all(isinstance(v, (float, int)) and math.isfinite(v) for v in values):
            raise ValueError(f"Invalid measurement at {hour}")
        _, humidity, rain, _, cloud, wind, direction, gust = values
        if not (0 <= humidity <= 100 and 0 <= cloud <= 100 and 0 <= direction <= 360
                and min(rain, wind, gust) >= 0):
            raise ValueError(f"Weather out of range at {hour}")
        yield (site, str(hour), *values)


def collect(folder, fetch):
    target = folder / WEATHER
    target.parent.mkdir(parents=True, exist_ok=True)
    sites = list(rows(STAGE / "weather/locations.csv"))
    with target.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("location_id", "hour_vn", *FIELDS))
        for site in sites:
            loc = site["location_id"]
            raw = fetch(query(site))
            data = json.loads(raw)
            writer.writerows(observations(data, loc))
            path = target.parent / f"{loc}.json"
            path.write_bytes(raw)
            site.update(grid_lat=data["latitude"], grid_lon=data["longitude"], source_url=query(site),
                        sha256=digest(path), downloaded_utc=datetime.now(timezone.utc).isoformat())
            print(f"{loc}: {len(data['hourly']['time'])} hours", flush=True)
    with (target.parent / "locations.csv").open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(sites[0]))
        writer.writeheader()
        writer.writerows(sites)
