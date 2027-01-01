"""Regression checks on the delivered 507-day serving snapshot."""
import unittest
from datetime import date
import json
import pandas as pd

from consumption.serving_client import FORECAST_DIR, load_context, load_hourly_features
from ingestion.context import ROOT, STAGE, validate
from processing.context import check


class ContextTests(unittest.TestCase):
    def test_sources(self):
        validate(STAGE)
        with self.assertRaises(ValueError):
            check((48672, 12168, 462544, 4, 4, 2400))

    def test_port_context(self):
        port, weather, notices, report = load_context()
        base = load_hourly_features("ALL")
        self.assertEqual(len(port), 12168)
        self.assertEqual(port.event_count.sum(), 115636)
        self.assertTrue((port.points == 4).all())
        self.assertFalse(port.isna().any().any())
        self.assertEqual(len(weather), 48672)
        self.assertEqual(notices.document_id.nunique(), 100)
        self.assertEqual(notices.issued_date.nunique(), 81)
        self.assertEqual(report["hours"], len(port))
        self.assertEqual(port.hour_ts.iloc[0], pd.Timestamp("2025-08-01"))
        self.assertEqual(port.hour_ts.iloc[-1], pd.Timestamp("2026-12-20 23:00"))
        pd.testing.assert_frame_equal(port[["hour_ts", "event_count"]].reset_index(drop=True),
                                      base[["hour_ts", "event_count"]], check_dtype=False)
        expected = weather.groupby("hour_vn").precipitation.mean().sort_index()
        expected.index = expected.index.as_unit("ns")
        actual = port.set_index("hour_ts").rain_mm
        actual.index = actual.index.as_unit("ns")
        pd.testing.assert_series_equal(actual, expected,
                                       check_names=False, check_dtype=False)
        counts = notices.groupby("issued_date").size()
        self.assertGreater(counts.max(), 1)
        prior = (port.hour_ts - pd.Timedelta(days=1)).dt.date.map(counts).fillna(0)
        self.assertTrue((port.notices_previous_day == prior).all())
        self.assertEqual(notices.loc[notices.document_id.str.startswith("2947/"), "issued_date"].item(),
                         date(2026, 11, 19))

    def test_matched_forecasts(self):
        out = FORECAST_DIR
        for key in ("all", "vung_tau_thi_vai"):
            def read(suffix):
                return pd.read_csv(out / f"predictions_{key}{suffix}.csv", parse_dates=["hour_ts"])
            base, extra = read(""), read("_context")
            self.assertEqual(len(extra), 1200)
            cols = ["hour_ts", "actual", "pred_naive_168h"]
            pd.testing.assert_frame_equal(base[cols], extra[cols], check_dtype=False)
            metrics = json.loads((out / f"metrics_{key}_context.json").read_text(encoding="utf-8"))
            self.assertEqual(metrics["epochs"], 25)
            self.assertAlmostEqual((extra.actual - extra.pred_gru).abs().mean(),
                                   metrics["results_on_test"]["gru"]["mae"], delta=0.001)

    def test_ship_search_is_literal(self):
        from streamlit.testing.v1 import AppTest
        app = AppTest.from_file(str(ROOT / "consumption/dashboard/app.py"), default_timeout=60).run()
        self.assertFalse(app.exception)
        # Lịch ngày 20/12 có cả tên tàu chứa dấu cộng và tàu có hô hiệu 5IM765.
        for keyword, expected in [
            ("HAI THUAN 06 (", []),
            ("[", []),
            ("+", ["MACALLAN 16 + RAUSAN"]),
            (" hai thuan 06 ", ["HAI THUAN 06"]),
            ("5im765", ["HAI THUAN 06"]),
        ]:
            with self.subTest(keyword=keyword):
                app.text_input[0].input(keyword).run()
                self.assertFalse(app.exception)
                self.assertEqual(app.dataframe[1].value["vessel_name"].tolist(), expected)

    def test_dashboard(self):
        from streamlit.testing.v1 import AppTest
        app = AppTest.from_file(str(ROOT / "consumption/dashboard/app.py"), default_timeout=60).run()
        self.assertFalse(app.exception)
        self.assertEqual(len(app.tabs), 5)
        app.toggle[0].set_value(True)
        app.selectbox[0].select("ALL")
        app.text_input[-1].input("2947/").run()
        self.assertFalse(app.exception)
        self.assertEqual(len(app.dataframe[-1].value), 1)
        app.text_input[-1].input("")
        app.checkbox[-1].check().run()
        self.assertFalse(app.exception)
        self.assertEqual(len(app.dataframe[-1].value), 39)


if __name__ == "__main__":
    unittest.main()
