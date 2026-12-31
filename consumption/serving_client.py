"""Lớp truy cập dữ liệu Gold cố định theo phiên bản (ánh xạ lớp API/SQL Interface sang Consumption).

Dashboard Streamlit và mô hình dự báo GRU cùng đọc qua module này để bảo đảm
tính đồng nhất dữ liệu (cùng batch_id, cùng Silver version và cùng Gold version).
"""

import json
import os
from pathlib import Path

import pandas as pd

DEFAULT_SNAPSHOT_DIR = Path(os.environ.get("SHIP_SNAPSHOT", Path(__file__).resolve().parent / "serving_snapshot"))
FORECAST_DIR = (DEFAULT_SNAPSHOT_DIR / "forecasts" if "SHIP_SNAPSHOT" in os.environ
                else Path(__file__).resolve().parent / "forecasting/outputs")


def load_context(snapshot_dir=DEFAULT_SNAPSHOT_DIR):
    report = json.loads((snapshot_dir / "_context.json").read_text())
    if report["base_application"] != load_metadata(snapshot_dir)["yarn_application_id"]:
        raise ValueError("Cần chạy lại processing.context cho phiên bản Gold hiện tại.")
    gold = _read_table("gold_port_context", snapshot_dir)
    gold["hour_ts"] = pd.to_datetime(gold.hour_ts, utc=True).dt.tz_convert("Asia/Ho_Chi_Minh").dt.tz_localize(None)
    weather = _read_table("silver_weather_hourly", snapshot_dir)
    if report["engine"] == "yarn":
        weather["hour_vn"] = pd.to_datetime(weather.hour_vn, utc=True).dt.tz_convert("Asia/Ho_Chi_Minh").dt.tz_localize(None)
    notices = _read_table("silver_maritime_notices", snapshot_dir)
    notices["issued_date"] = pd.to_datetime(notices.issued_date).dt.date
    return gold.sort_values("hour_ts"), weather, notices, report


def load_metadata(snapshot_dir: Path = DEFAULT_SNAPSHOT_DIR) -> dict:
    """Đọc metadata phiên bản Gold/Silver và mã đợt đã xuất từ Hive Metastore."""
    meta_path = Path(snapshot_dir) / "_serving_meta.json"
    if not meta_path.is_file():
        raise FileNotFoundError(
            f"Chưa có snapshot Gold tại {meta_path}. Hãy chạy processing/silver_to_gold/job.py trên YARN trước."
        )
    return json.loads(meta_path.read_text(encoding="utf-8"))


def _read_table(name: str, snapshot_dir: Path = DEFAULT_SNAPSHOT_DIR) -> pd.DataFrame:
    folder = Path(snapshot_dir) / name
    if not folder.exists():
        raise FileNotFoundError(f"Thiếu bảng phục vụ {name} trong {snapshot_dir}.")
    return pd.read_parquet(folder)


def load_traffic_hourly_route(snapshot_dir: Path = DEFAULT_SNAPSHOT_DIR) -> pd.DataFrame:
    """Đọc bảng Gold tổng hợp lượt tàu và tổng DWT theo giờ x thứ x tuyến."""
    df = _read_table("gold_traffic_hourly_route", snapshot_dir)
    df["schedule_date"] = pd.to_datetime(df["schedule_date"]).dt.date
    return df


def load_ship_details(snapshot_dir: Path = DEFAULT_SNAPSHOT_DIR) -> pd.DataFrame:
    """Đọc bảng Gold tra cứu chi tiết tàu."""
    df = _read_table("gold_ship_details", snapshot_dir)
    df["schedule_date"] = pd.to_datetime(df["schedule_date"]).dt.date
    return df


def load_hourly_features(series_id: str | None = None, snapshot_dir: Path = DEFAULT_SNAPSHOT_DIR) -> pd.DataFrame:
    """Đọc bảng Gold chuỗi thời gian đều 12.168 giờ kèm đặc trưng lag/rolling (giờ Việt Nam +07:00)."""
    df = _read_table("gold_hourly_features", snapshot_dir)
    # Spark lưu TIMESTAMP trong Parquet theo UTC -> đổi về Asia/Ho_Chi_Minh rồi bỏ tz để hiển thị chuẩn.
    df["hour_ts"] = pd.to_datetime(df["hour_ts"], utc=True).dt.tz_convert("Asia/Ho_Chi_Minh").dt.tz_localize(None)
    if series_id:
        df = df[df["series_id"] == series_id].copy()
    return df.sort_values("hour_ts").reset_index(drop=True)


def load_ingestion_audit(snapshot_dir: Path = DEFAULT_SNAPSHOT_DIR) -> pd.DataFrame:
    """Đọc bảng audit lịch sử nạp & cập nhật dữ liệu (phục vụ giám sát độ trễ/cập nhật trên BI)."""
    df = _read_table("ingestion_audit", snapshot_dir)
    df["run_ts"] = pd.to_datetime(df["run_ts"])
    return df.sort_values("run_ts", ascending=False).reset_index(drop=True)
