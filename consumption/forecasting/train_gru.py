"""Mô hình GRU cơ bản dự báo lưu lượng tàu giờ kế tiếp từ phiên bản Gold cố định (tỷ trọng minh họa ~15%).

- Đọc đúng 1 phiên bản Delta Gold qua consumption/serving_client.py.
- Chia tập chặt theo thời gian: Train (08/2025-08/2026), Val (09-10/2026), Test (11-12/2026).
- So sánh MAE/RMSE với đường cơ sở Naive Seasonal (cùng giờ tuần trước: lag_168h).
- Ngưỡng cảnh báo tắc nghẽn (P90, P95) chỉ tính từ tập Train để tránh rò rỉ dữ liệu tương lai.
"""

import argparse
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import torch
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
from sklearn.preprocessing import StandardScaler
from torch import nn
from torch.utils.data import DataLoader, TensorDataset

from consumption.serving_client import FORECAST_DIR, load_hourly_features, load_metadata, load_context

OUTPUT_DIR = FORECAST_DIR
TRAIN_END = pd.Timestamp("2026-08-31 23:00:00")
VAL_END = pd.Timestamp("2026-10-31 23:00:00")
LOOKBACK = 24


class SimpleGRU(nn.Module):
    """Mạng GRU 1 lớp gọn nhẹ dự báo số lượt tàu ở khung giờ kế tiếp."""

    def __init__(self, input_size: int, hidden_size: int = 32):
        super().__init__()
        self.gru = nn.GRU(input_size=input_size, hidden_size=hidden_size, num_layers=1, batch_first=True)
        self.fc = nn.Linear(hidden_size, 1)

    def forward(self, x):
        out, _ = self.gru(x)
        return self.fc(out[:, -1, :]).squeeze(-1)


def prepare_features(df: pd.DataFrame) -> pd.DataFrame:
    """Chuẩn bị đặc trưng chu kỳ giờ/thứ và bỏ 168 giờ đầu warm-up chưa đủ lag_168h."""
    data = df.copy().sort_values("hour_ts").reset_index(drop=True)
    # Chuẩn hóa giờ/thứ dạng sin-cos để mạng nắm tính chu kỳ 24h và 7 ngày.
    data["hour_sin"] = np.sin(2 * np.pi * data["hour_of_day"] / 24.0)
    data["hour_cos"] = np.cos(2 * np.pi * data["hour_of_day"] / 24.0)
    data["weekday_sin"] = np.sin(2 * np.pi * (data["weekday"] - 1) / 7.0)
    data["weekday_cos"] = np.cos(2 * np.pi * (data["weekday"] - 1) / 7.0)
    return data


def build_sequences(values: np.ndarray, targets: np.ndarray, timestamps: np.ndarray, naive_168: np.ndarray, lookback: int):
    """Tạo cửa sổ trượt [t-lookback .. t-1] để dự báo giá trị tại mốc t (0% data leakage)."""
    xs, ys, ts_list, naive_list = [], [], [], []
    for idx in range(lookback, len(values)):
        # Bỏ các mốc nằm trong 168 giờ đầu warm-up chưa có đủ lag_168h.
        if np.isnan(naive_168[idx]) or np.isnan(values[idx - lookback : idx]).any():
            continue
        xs.append(values[idx - lookback : idx])
        ys.append(targets[idx])
        ts_list.append(timestamps[idx])
        naive_list.append(naive_168[idx])
    return (
        np.asarray(xs, dtype=np.float32),
        np.asarray(ys, dtype=np.float32),
        np.asarray(ts_list),
        np.asarray(naive_list, dtype=np.float32),
    )


def classify_alert(value: float, p90: float, p95: float) -> str:
    if value >= p95:
        return "Nguy cơ tắc nghẽn cao (>= P95)"
    if value >= p90:
        return "Cảnh báo lưu lượng cao (>= P90)"
    return "Bình thường"


def save_forecast_plot(pred_df: pd.DataFrame, series_id: str, p90: float, p95: float, out_path: Path):
    """Vẽ 14 ngày cuối tập Test (Thực tế vs GRU vs Naive Seasonal + ngưỡng cảnh báo)."""
    tail = pred_df.tail(24 * 14)
    fig, ax = plt.subplots(figsize=(12, 4.5))
    ax.plot(tail["hour_ts"], tail["actual"], label="Thực tế (Gold)", linewidth=1.6, color="#1f77b4")
    ax.plot(tail["hour_ts"], tail["pred_gru"], label="Dự báo GRU", linewidth=1.4, color="#d62728")
    ax.plot(tail["hour_ts"], tail["pred_naive_168h"], label="Naive Seasonal (t - 168h)", linewidth=1.0, linestyle="--", color="#7f7f7f", alpha=0.8)
    ax.axhline(p90, color="#ff7f0e", linestyle=":", linewidth=1.3, label=f"Ngưỡng cảnh báo P90 = {p90:.1f}")
    ax.axhline(p95, color="#8b0000", linestyle="-.", linewidth=1.3, label=f"Ngưỡng cao điểm P95 = {p95:.1f}")
    ax.set_title(f"Dự báo lưu lượng tàu theo giờ — Tuyến {series_id} (14 ngày cuối tập Test)")
    ax.set_xlabel("Thời gian (giờ)")
    ax.set_ylabel("Số lượt tàu / giờ")
    ax.legend(loc="upper right", fontsize=8)
    ax.grid(True, alpha=0.3)
    fig.tight_layout()
    fig.savefig(out_path, dpi=150)
    plt.close(fig)


def train_and_evaluate(series_id: str = "VUNG_TAU_THI_VAI", epochs: int = 20, context=False):
    torch.manual_seed(42)
    np.random.seed(42)

    meta = load_metadata()
    raw_df = load_hourly_features(series_id=series_id)
    assert len(raw_df) == 12168, f"Kỳ vọng đủ 12.168 mốc giờ nhưng nhận {len(raw_df)}"

    df = prepare_features(raw_df)
    # Bỏ timezone nếu Pandas tải timestamp có tz để so sánh nhất quán với mốc ngày.
    if getattr(df["hour_ts"].dt, "tz", None) is not None:
        df["hour_ts"] = df["hour_ts"].dt.tz_convert("Asia/Ho_Chi_Minh").dt.tz_localize(None)

    feature_cols = [
        "event_count",
        "hour_sin",
        "hour_cos",
        "weekday_sin",
        "weekday_cos",
        "lag_24h",
        "lag_168h",
        "rolling_mean_24h",
    ]

    if context:
        port, _, _, report = load_context()
        extra = ["temperature_c", "rain_mm", "wind_kmh", "gust_kmh", "notices_previous_day"]
        df = df.merge(port[["hour_ts", *extra]], how="left", on="hour_ts", validate="one_to_one")
        if df[extra].isna().any().any():
            raise ValueError("Missing hourly context")
        feature_cols.extend(extra)

    # Fit StandardScaler CHỈ trên tập Train (tránh data leakage).
    train_mask_raw = (df["hour_ts"] <= TRAIN_END) & df["lag_168h"].notna()
    scaler = StandardScaler()
    scaler.fit(df.loc[train_mask_raw, feature_cols].values)

    scaled_all = np.full((len(df), len(feature_cols)), np.nan, dtype=np.float32)
    valid_rows = df[feature_cols].notna().all(axis=1)
    scaled_all[valid_rows] = scaler.transform(df.loc[valid_rows, feature_cols].values)

    X_all, y_all, ts_all, naive_all = build_sequences(
        scaled_all,
        df["event_count"].values.astype(np.float32),
        df["hour_ts"].values,
        df["lag_168h"].values.astype(np.float32),
        LOOKBACK,
    )

    ts_series = pd.to_datetime(ts_all)
    is_train = ts_series <= TRAIN_END
    is_val = (ts_series > TRAIN_END) & (ts_series <= VAL_END)
    is_test = ts_series > VAL_END

    X_train, y_train = X_all[is_train], y_all[is_train]
    X_val, y_val = X_all[is_val], y_all[is_val]
    X_test, y_test = X_all[is_test], y_all[is_test]
    ts_test, naive_test = ts_series[is_test], naive_all[is_test]

    train_loader = DataLoader(TensorDataset(torch.from_numpy(X_train), torch.from_numpy(y_train)), batch_size=64, shuffle=True)
    model = SimpleGRU(input_size=len(feature_cols), hidden_size=32)
    optimizer = torch.optim.Adam(model.parameters(), lr=1e-3)
    loss_fn = nn.MSELoss()

    best_val_loss = float("inf")
    best_state = None
    X_val_t, y_val_t = torch.from_numpy(X_val), torch.from_numpy(y_val)

    for epoch in range(1, epochs + 1):
        model.train()
        for xb, yb in train_loader:
            optimizer.zero_grad()
            loss = loss_fn(model(xb), yb)
            loss.backward()
            optimizer.step()

        model.eval()
        with torch.no_grad():
            val_loss = float(loss_fn(model(X_val_t), y_val_t).item())
        if val_loss < best_val_loss:
            best_val_loss = val_loss
            best_state = {k: v.clone() for k, v in model.state_dict().items()}

    model.load_state_dict(best_state)
    model.eval()
    with torch.no_grad():
        pred_train = np.clip(model(torch.from_numpy(X_train)).numpy(), 0.0, None)
        pred_gru = np.clip(model(torch.from_numpy(X_test)).numpy(), 0.0, None)

    # Tính ngưỡng cảnh báo P90/P95 theo phân phối dự báo trên TẬP TRAIN (không nhìn vào Test).
    p90 = round(float(np.quantile(pred_train, 0.90)), 2)
    p95 = round(float(np.quantile(pred_train, 0.95)), 2)

    mae_gru = float(mean_absolute_error(y_test, pred_gru))
    rmse_gru = float(root_mean_squared_error(y_test, pred_gru))
    mae_naive = float(mean_absolute_error(y_test, naive_test))
    rmse_naive = float(root_mean_squared_error(y_test, naive_test))

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    pred_df = pd.DataFrame(
        {
            "hour_ts": ts_test,
            "actual": y_test,
            "pred_gru": np.round(pred_gru, 3),
            "pred_naive_168h": naive_test,
        }
    )
    pred_df["alert_level"] = pred_df["pred_gru"].apply(lambda v: classify_alert(v, p90, p95))

    key = series_id.lower() + ("_context" if context else "")
    pred_csv = OUTPUT_DIR / f"predictions_{key}.csv"
    plot_png = OUTPUT_DIR / f"forecast_{key}.png"
    metrics_json = OUTPUT_DIR / f"metrics_{key}.json"

    pred_df.to_csv(pred_csv, index=False, encoding="utf-8-sig")
    save_forecast_plot(pred_df, series_id, p90, p95, plot_png)

    metrics = {
        "features": feature_cols,
        "epochs": epochs,
        "context": report if context else None,
        "series_id": series_id,
        "batch_id_base": meta["batch_id_base"],
        "silver_version": meta["silver_version"],
        "gold_hourly_features_version": meta["gold_versions"]["gold_hourly_features"],
        "lookback_hours": LOOKBACK,
        "warmup_dropped_hours": 168,
        "splits": {
            "train": {"start": str(ts_series[is_train].min()), "end": str(ts_series[is_train].max()), "samples": int(is_train.sum())},
            "val": {"start": str(ts_series[is_val].min()), "end": str(ts_series[is_val].max()), "samples": int(is_val.sum())},
            "test": {"start": str(ts_test.min()), "end": str(ts_test.max()), "samples": int(is_test.sum())},
        },
        "thresholds_from_train": {"p90_warn": p90, "p95_high": p95},
        "results_on_test": {
            "gru": {"mae": round(mae_gru, 4), "rmse": round(rmse_gru, 4)},
            "naive_seasonal_168h": {"mae": round(mae_naive, 4), "rmse": round(rmse_naive, 4)},
            "mae_improvement_pct": round((mae_naive - mae_gru) / mae_naive * 100.0, 2),
            "rmse_improvement_pct": round((rmse_naive - rmse_gru) / rmse_naive * 100.0, 2),
        },
        "test_alerts_count": {
            "warn_or_higher": int((pred_df["pred_gru"] >= p90).sum()),
            "high_risk": int((pred_df["pred_gru"] >= p95).sum()),
        },
    }
    metrics_json.write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(metrics, indent=2, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description="Huấn luyện và đánh giá GRU cơ bản từ bảng Gold.")
    parser.add_argument("--series-id", default="VUNG_TAU_THI_VAI")
    parser.add_argument("--epochs", type=int, default=20)
    parser.add_argument("--context", action="store_true")
    args = parser.parse_args()
    train_and_evaluate(series_id=args.series_id, epochs=args.epochs, context=args.context)


if __name__ == "__main__":
    main()
