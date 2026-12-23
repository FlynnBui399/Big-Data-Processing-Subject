"""Đối chiếu tự động số liệu Proposal (115.546) <-> Bronze (115.636) <-> Silver (Mục 4.5.1)."""

from pyspark.sql import functions as F

from governance.catalog.spark_session import get_spark

PROPOSAL_REF = {
    "ARRIVAL": {"rows": 44799, "peak_hour": 10, "peak_count": 3160},
    "DEPARTURE": {"rows": 44508, "peak_hour": 13, "peak_count": 2851},
    "SHIFTING": {"rows": 26239, "peak_hour": 10, "peak_count": 1718},
}
BRONZE_REF = {
    "ARRIVAL": {"rows": 44829, "peak_hour": 10, "peak_count": 3160},
    "DEPARTURE": {"rows": 44536, "peak_hour": 13, "peak_count": 2854},
    "SHIFTING": {"rows": 26271, "peak_hour": 10, "peak_count": 1719},
}


def main():
    spark = get_spark("LH03-Reconcile-Silver")
    try:
        df = spark.table("ship_lakehouse.silver_ship_events")

        print("=== ĐỐI CHIẾU SỐ DÒNG & GIỜ CAO ĐIỂM (PROPOSAL <-> BRONZE <-> SILVER) ===")
        total_silver = 0
        for act in ["ARRIVAL", "DEPARTURE", "SHIFTING"]:
            sub = df.filter(F.col("activity_type") == act)
            cnt = sub.count()
            total_silver += cnt
            peak = (
                sub.groupBy(F.hour("event_ts").alias("h"))
                .count()
                .orderBy(F.desc("count"), F.asc("h"))
                .first()
            )
            prop = PROPOSAL_REF[act]
            brz = BRONZE_REF[act]
            print(
                f"  {act:10s} | Proposal: {prop['rows']:6d} ({prop['peak_hour']}h:{prop['peak_count']}) "
                f"| Bronze: {brz['rows']:6d} ({brz['peak_hour']}h:{brz['peak_count']}) "
                f"| Silver: {cnt:6d} ({peak['h']}h:{peak['count']})"
            )
            assert cnt == brz["rows"], f"Lệch số dòng Silver so với Bronze ở {act}"
            assert peak["h"] == brz["peak_hour"] and peak["count"] == brz["peak_count"], f"Lệch giờ cao điểm ở {act}"

        months = df.select("year_month").distinct().count()
        routes = df.select("route_id").distinct().count()
        exact_dups = df.filter("is_exact_duplicate = true").count()
        star_cnt = df.filter("is_marked_star = true").count()
        null_cs = df.filter("call_sign IS NULL").count()
        null_dwt = df.filter("dwt IS NULL").count()
        total_dwt = df.agg(F.sum(F.coalesce("dwt", F.lit(0.0)))).first()[0]

        print("\n=== THỐNG KÊ CHẤT LƯỢNG SILVER ===")
        print(f"  Tổng dòng Silver     : {total_silver} (khớp 100% Bronze, chênh +{total_silver - 115546} so với Proposal)")
        print(f"  Số phân vùng tháng   : {months} (kỳ vọng 17: 2025-08 -> 2026-12)")
        print(f"  Số tuyến chuẩn hóa   : {routes} (kỳ vọng 13, gồm UNKNOWN)")
        print(f"  Trùng hệt nguồn      : {exact_dups} (kỳ vọng 13)")
        print(f"  Có tiền tố '*'       : {star_cnt} (kỳ vọng 51456)")
        print(f"  Thiếu/giả Hô hiệu    : {null_cs} (35828 rỗng + 48 chuỗi giả = 35876)")
        print(f"  Thiếu DWT            : {null_dwt} (kỳ vọng 188)")
        print(f"  Tổng DWT toàn đợt    : {total_dwt:,.2f}")

        assert total_silver == 115636
        assert months == 17
        assert routes == 13
        assert exact_dups == 13
        assert star_cnt == 51456
        assert null_cs == 35876
        assert null_dwt == 188
        print("\nPASS: Đối chiếu tự động Silver <-> Bronze khớp tuyệt đối 100%.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
