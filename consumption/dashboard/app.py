"""Dashboard BI & Dự báo lưu lượng tàu đọc trực tiếp từ tầng Gold cố định phiên bản."""

import json
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from consumption.serving_client import (
    load_ingestion_audit,
    load_metadata,
    load_ship_details,
    load_traffic_hourly_route,
)

FORECAST_OUT = ROOT / "consumption" / "forecasting" / "outputs"
WEEKDAY_ORDER = ["Thứ 2", "Thứ 3", "Thứ 4", "Thứ 5", "Thứ 6", "Thứ 7", "Chủ Nhật"]
ACTIVITY_LABELS = {"ARRIVAL": "Tàu đến", "DEPARTURE": "Tàu rời", "SHIFTING": "Di chuyển"}

st.set_page_config(page_title="Lakehouse Lịch Tàu TP.HCM", layout="wide")


@st.cache_data
def get_data():
    return (
        load_metadata(),
        load_traffic_hourly_route(),
        load_ship_details(),
        load_ingestion_audit(),
    )


def main():
    meta, traffic, details, audit = get_data()

    st.title("Phân tích Lịch Tàu Cảng vụ Hàng hải TP.HCM — Tầng Gold Lakehouse")
    st.caption(
        f"Batch chuẩn: `{meta['batch_id_base']}` · Silver `v{meta['silver_version']}` · "
        f"Gold `v{meta['gold_versions']['gold_traffic_hourly_route']}` · "
        f"Xuất từ YARN job `{meta['yarn_application_id']}` lúc {meta['exported_at']}"
    )

    # Bộ lọc dùng chung ở Sidebar
    st.sidebar.header("Bộ lọc dữ liệu Gold")
    min_date, max_date = traffic["schedule_date"].min(), traffic["schedule_date"].max()
    date_range = st.sidebar.date_input("Khoảng ngày", value=(min_date, max_date), min_value=min_date, max_value=max_date)
    start_d, end_d = date_range if isinstance(date_range, tuple) and len(date_range) == 2 else (min_date, max_date)

    act_options = sorted(traffic["activity_type"].unique())
    selected_acts = st.sidebar.multiselect(
        "Loại hoạt động", act_options, default=act_options, format_func=lambda x: ACTIVITY_LABELS.get(x, x)
    )
    route_options = sorted(traffic["route_name"].unique())
    selected_routes = st.sidebar.multiselect("Tuyến luồng", route_options, default=route_options)

    filtered = traffic[
        (traffic["schedule_date"] >= start_d)
        & (traffic["schedule_date"] <= end_d)
        & (traffic["activity_type"].isin(selected_acts))
        & (traffic["route_name"].isin(selected_routes))
    ]

    # Hàng KPI tổng quan
    c1, c2, c3, c4 = st.columns(4)
    total_events = int(filtered["event_count"].sum())
    total_dwt = float(filtered["total_dwt"].sum())
    peak_row = filtered.groupby("hour_of_day")["event_count"].sum()
    peak_hour_text = f"{int(peak_row.idxmax()):02d}:00 ({int(peak_row.max()):,} lượt)" if len(peak_row) else "—"

    c1.metric("Tổng số lượt hoạt động", f"{total_events:,}")
    c2.metric("Tổng trọng tải DWT", f"{total_dwt / 1e6:,.2f} triệu tấn")
    c3.metric("Khung giờ cao điểm", peak_hour_text)
    c4.metric("Số tuyến luồng hiển thị", f"{filtered['route_id'].nunique()} / 13")

    tab1, tab2, tab3, tab4 = st.tabs(
        ["1. Heatmap Giờ × Thứ", "2. Xếp hạng Tuyến luồng", "3. Tra cứu Danh sách Tàu", "4. Dự báo GRU & Giám sát Cập nhật"]
    )

    with tab1:
        metric_choice = st.radio("Chỉ số hiển thị", ["Số lượt tàu", "Tổng DWT (tấn)"], horizontal=True)
        val_col = "event_count" if metric_choice == "Số lượt tàu" else "total_dwt"
        pivot = (
            filtered.pivot_table(index="weekday_label", columns="hour_of_day", values=val_col, aggfunc="sum", fill_value=0)
            .reindex(index=WEEKDAY_ORDER, columns=list(range(24)), fill_value=0)
        )
        fig_heat = px.imshow(
            pivot,
            labels={"x": "Giờ trong ngày (0–23h)", "y": "Thứ trong tuần", "color": metric_choice},
            color_continuous_scale="YlOrRd",
            aspect="auto",
        )
        fig_heat.update_layout(height=420)
        st.plotly_chart(fig_heat, width="stretch")

    with tab2:
        route_rank = (
            filtered.groupby(["route_id", "route_name"], as_index=False)
            .agg(total_events=("event_count", "sum"), total_dwt=("total_dwt", "sum"))
            .sort_values("total_events", ascending=False)
        )
        col_a, col_b = st.columns(2)
        with col_a:
            fig_cnt = px.bar(
                route_rank, x="total_events", y="route_name", orientation="h",
                title="Xếp hạng tuyến theo số lượt tàu", labels={"total_events": "Tổng lượt", "route_name": "Tuyến luồng"},
            )
            fig_cnt.update_layout(yaxis={"categoryorder": "total ascending"}, height=420)
            st.plotly_chart(fig_cnt, width="stretch")
        with col_b:
            fig_dwt = px.bar(
                route_rank, x="total_dwt", y="route_name", orientation="h",
                title="Xếp hạng tuyến theo tổng DWT (tấn)", labels={"total_dwt": "Tổng DWT", "route_name": "Tuyến luồng"},
            )
            fig_dwt.update_layout(yaxis={"categoryorder": "total ascending"}, height=420)
            st.plotly_chart(fig_dwt, width="stretch")
        st.dataframe(route_rank, width="stretch", hide_index=True)

    with tab3:
        st.subheader("Tra cứu chi tiết tàu theo khung giờ và tuyến luồng")
        f1, f2, f3 = st.columns(3)
        selected_day = f1.date_input("Chọn ngày xem danh sách", value=max_date, min_value=min_date, max_value=max_date)
        hour_range = f2.slider("Khung giờ", 0, 23, (8, 14))
        keyword = f3.text_input("Tìm tên tàu hoặc hô hiệu", "")

        ship_view = details[
            (details["schedule_date"] == selected_day)
            & (details["hour_of_day"] >= hour_range[0])
            & (details["hour_of_day"] <= hour_range[1])
            & (details["activity_type"].isin(selected_acts))
            & (details["route_name"].isin(selected_routes))
        ]
        if keyword.strip():
            kw = keyword.strip().upper()
            ship_view = ship_view[
                ship_view["vessel_name"].fillna("").str.upper().str.contains(kw)
                | ship_view["call_sign"].fillna("").str.upper().str.contains(kw)
            ]

        cols_show = [
            "hour_of_day", "activity_type", "vessel_name", "call_sign", "route_name",
            "dwt", "length_m", "cargo_type", "cargo_quantity", "anchorage_from", "anchorage_to", "tug_count", "agent",
        ]
        st.write(f"Tìm thấy **{len(ship_view):,}** lượt hoạt động ngày `{selected_day}` trong khung `{hour_range[0]:02d}h–{hour_range[1]:02d}h`.")
        st.dataframe(ship_view[cols_show].sort_values(["hour_of_day", "vessel_name"]), width="stretch", hide_index=True)

    with tab4:
        st.subheader("Dự báo lưu lượng giờ kế tiếp (GRU cơ bản vs Naive Seasonal 168h)")
        series_choice = st.selectbox("Chọn chuỗi dự báo", ["VUNG_TAU_THI_VAI", "ALL"])
        m_path = FORECAST_OUT / f"metrics_{series_choice.lower()}.json"
        p_path = FORECAST_OUT / f"predictions_{series_choice.lower()}.csv"

        if m_path.is_file() and p_path.is_file():
            m = json.loads(m_path.read_text(encoding="utf-8"))
            preds = pd.read_csv(p_path, parse_dates=["hour_ts"])
            p90 = m["thresholds_from_train"]["p90_warn"]
            p95 = m["thresholds_from_train"]["p95_high"]

            k1, k2, k3, k4 = st.columns(4)
            k1.metric("GRU MAE (Test)", f"{m['results_on_test']['gru']['mae']:.4f}")
            k2.metric("Naive Seasonal MAE", f"{m['results_on_test']['naive_seasonal_168h']['mae']:.4f}")
            k3.metric("GRU RMSE (Test)", f"{m['results_on_test']['gru']['rmse']:.4f}")
            k4.metric("Naive Seasonal RMSE", f"{m['results_on_test']['naive_seasonal_168h']['rmse']:.4f}")

            st.caption(
                f"Đọc cố định `gold_hourly_features` v{m['gold_hourly_features_version']} · "
                f"Train: {m['splits']['train']['samples']:,}h · Val: {m['splits']['val']['samples']:,}h · "
                f"Test: {m['splits']['test']['samples']:,}h · Ngưỡng Train: P90={p90:.1f}, P95={p95:.1f}"
            )

            tail = preds.tail(24 * 14)
            fig_fc = go.Figure()
            fig_fc.add_trace(go.Scatter(x=tail["hour_ts"], y=tail["actual"], name="Thực tế (Gold)", line=dict(width=2)))
            fig_fc.add_trace(go.Scatter(x=tail["hour_ts"], y=tail["pred_gru"], name="Dự báo GRU", line=dict(width=2)))
            fig_fc.add_trace(go.Scatter(x=tail["hour_ts"], y=tail["pred_naive_168h"], name="Naive Seasonal (168h)", line=dict(dash="dash", width=1.2)))
            fig_fc.add_hline(y=p90, line_dash="dot", line_color="orange", annotation_text=f"Cảnh báo P90 = {p90:.1f}")
            fig_fc.add_hline(y=p95, line_dash="dashdot", line_color="red", annotation_text=f"Cao điểm P95 = {p95:.1f}")
            fig_fc.update_layout(height=400, xaxis_title="Thời gian", yaxis_title="Số lượt tàu / giờ")
            st.plotly_chart(fig_fc, width="stretch")

            alerts_df = preds[preds["pred_gru"] >= p90].sort_values("pred_gru", ascending=False).head(25)
            st.write(f"Top khung giờ dự báo vượt ngưỡng cảnh báo (>= {p90:.1f} tàu/giờ) trong tập Test:")
            st.dataframe(alerts_df, width="stretch", hide_index=True)
        else:
            st.info(f"Chưa có kết quả dự báo cho `{series_choice}`. Chạy `python -m consumption.forecasting.train_gru --series-id {series_choice}`.")

        st.divider()
        st.subheader("Giám sát độ trễ & Lịch sử cập nhật Lakehouse (ship_lakehouse.ingestion_audit)")
        st.dataframe(audit, width="stretch", hide_index=True)


if __name__ == "__main__":
    main()
