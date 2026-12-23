"""Vẽ biểu đồ so sánh dung lượng lưu trữ và tốc độ truy vấn CSV vs Delta (Mục 4.5.2 Word)."""

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

OUTPUT_DIR = Path(__file__).resolve().parent / "outputs"


def main():
    data = json.loads((OUTPUT_DIR / "benchmark_results.json").read_text(encoding="utf-8"))
    records = data["benchmarks"]

    def short_rows(n: int) -> str:
        return f"{n / 1e6:.2f}M" if n >= 1_000_000 else f"{n / 1e3:.0f}K"

    scales = [f"{r['scale']}\n({short_rows(r['rows'])})" for r in records]
    x = np.arange(len(scales))
    w = 0.34

    csv_mb = [r["storage"]["csv_logical_mb"] for r in records]
    dlt_mb = [r["storage"]["delta_logical_mb"] for r in records]
    q1_csv = [r["q1_3months_hour_route"]["csv_median_sec"] for r in records]
    q1_dlt = [r["q1_3months_hour_route"]["delta_median_sec"] for r in records]
    q2_csv = [r["q2_1month_route_rank"]["csv_median_sec"] for r in records]
    q2_dlt = [r["q2_1month_route_rank"]["delta_median_sec"] for r in records]

    fig, axes = plt.subplots(1, 3, figsize=(14, 4.4))

    # Biểu đồ 1: Dung lượng lưu trữ logic (MB)
    b1 = axes[0].bar(x - w / 2, csv_mb, w, label="CSV thô", color="#d95f02")
    b2 = axes[0].bar(x + w / 2, dlt_mb, w, label="Delta/Parquet (year_month)", color="#1b9e77")
    axes[0].set_title("Dung lượng lưu trữ logic (MB)")
    axes[0].set_xticks(x, scales)
    axes[0].set_ylabel("MB (chưa nhân bản)")
    axes[0].legend(fontsize=8)
    axes[0].grid(axis="y", alpha=0.3)
    axes[0].bar_label(b1, fmt="%.1f", padding=2, fontsize=8)
    axes[0].bar_label(b2, fmt="%.1f", padding=2, fontsize=8)

    # Biểu đồ 2: Thời gian truy vấn Q1 (3 tháng, giờ x tuyến)
    b3 = axes[1].bar(x - w / 2, q1_csv, w, label="CSV thô", color="#d95f02")
    b4 = axes[1].bar(x + w / 2, q1_dlt, w, label="Delta/Parquet (year_month)", color="#1b9e77")
    axes[1].set_title("Trung vị thời gian Q1 (3 tháng)")
    axes[1].set_xticks(x, scales)
    axes[1].set_ylabel("Giây (thấp hơn là nhanh hơn)")
    axes[1].legend(fontsize=8)
    axes[1].grid(axis="y", alpha=0.3)
    axes[1].bar_label(b3, fmt="%.2fs", padding=2, fontsize=8)
    axes[1].bar_label(b4, fmt="%.2fs", padding=2, fontsize=8)

    # Biểu đồ 3: Thời gian truy vấn Q2 (1 tháng đơn 2026-11)
    b5 = axes[2].bar(x - w / 2, q2_csv, w, label="CSV thô", color="#d95f02")
    b6 = axes[2].bar(x + w / 2, q2_dlt, w, label="Delta/Parquet (year_month)", color="#1b9e77")
    axes[2].set_title("Trung vị thời gian Q2 (1 tháng)")
    axes[2].set_xticks(x, scales)
    axes[2].set_ylabel("Giây (thấp hơn là nhanh hơn)")
    axes[2].legend(fontsize=8)
    axes[2].grid(axis="y", alpha=0.3)
    axes[2].bar_label(b5, fmt="%.2fs", padding=2, fontsize=8)
    axes[2].bar_label(b6, fmt="%.2fs", padding=2, fontsize=8)

    fig.suptitle(f"Benchmark CSV vs Delta Lake phân vùng tháng trên YARN ({data['yarn_application_id']})", fontsize=11)
    fig.tight_layout()
    out_png = OUTPUT_DIR / "benchmark_chart.png"
    fig.savefig(out_png, dpi=150)
    plt.close(fig)
    print(f"Đã xuất biểu đồ Benchmark tại {out_png}")


if __name__ == "__main__":
    main()
