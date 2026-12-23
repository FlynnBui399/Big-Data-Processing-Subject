"""Unit test cho các quy tắc chuẩn hóa Bronze -> Silver (chạy local nhanh không cần YARN)."""

import csv
import tempfile
import unittest
from pathlib import Path

from governance.catalog.spark_session import get_spark
from processing.bronze_to_silver.transforms import SILVER_COLUMNS, build_silver_dataframe

ROUTE_MAPPING = "/workspace/governance/schemas/route_mapping.json"

DEN_COLS = [
    "Ngày lịch", "STT", "Tên tàu", "Quốc tịch", "Hô hiệu", "DWT", "Chiều dài", "Mớn nước",
    "Loại hàng hóa", "Vị trí neo đậu", "Dự kiến đến VT", "Thời gian rời VT",
    "Tàu lai", "Đại lý", "Tuyến luồng", "batch_id", "ingest_ts",
]
ROI_COLS = [
    "Ngày lịch", "STT", "Tên tàu", "Quốc tịch", "Hô hiệu", "DWT", "Chiều dài", "Mớn nước",
    "Loại hàng hóa", "Vị trí neo đậu", "Dự kiến rời SG",
    "Tàu lai", "Đại lý", "Tuyến luồng", "batch_id", "ingest_ts",
]
DC_COLS = [
    "Ngày lịch", "STT", "Tên tàu", "Quốc tịch", "Hô hiệu", "DWT", "Chiều dài", "Mớn nước",
    "Loại hàng hóa", "Vị trí neo đậu Từ", "Vị trí neo đậu Đến", "Giờ dời",
    "Tàu lai", "Đại lý", "Tuyến luồng", "batch_id", "ingest_ts",
]


def write_csv(path: Path, headers: list[str], rows: list[dict]):
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=headers)
        writer.writeheader()
        for r in rows:
            writer.writerow(r)


class SilverTransformTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("LH03-UnitTests", local=True)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_edge_cases_normalization_and_keys(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            common = {
                "Quốc tịch": "VIET NAM",
                "Mớn nước": "3.2",
                "Tàu lai": "",
                "batch_id": "20261222T212424_4fff9eb8",
                "ingest_ts": "2026-12-22T21:24:24+07:00",
            }
            # 1) Tàu đến: tiền tố '*', XANG MOGAS 95 6884, cặp SA LAN TU HANH trùng khóa khác DWT, và 1 cặp trùng hệt nguồn.
            write_csv(
                folder / "tau_den.csv",
                DEN_COLS,
                [
                    {
                        **common, "Ngày lịch": "2025-11-07", "STT": "57", "Tên tàu": "* SA LAN TU HANH",
                        "Hô hiệu": "", "DWT": "1493", "Chiều dài": "60.0", "Loại hàng hóa": "XANG MOGAS 95 6884",
                        "Vị trí neo đậu": "BP1", "Dự kiến đến VT": "10:00", "Thời gian rời VT": "",
                        "Tàu lai": "LAI 1, LAI 2", "Đại lý": "DAI LY A", "Tuyến luồng": "SONG DINH",
                    },
                    {
                        **common, "Ngày lịch": "2025-11-07", "STT": "58", "Tên tàu": "* SA LAN TU HANH",
                        "Hô hiệu": "", "DWT": "1350", "Chiều dài": "55.0", "Loại hàng hóa": "TÔN CUỘN 170",
                        "Vị trí neo đậu": "BP1", "Dự kiến đến VT": "10:00", "Thời gian rời VT": "11:30",
                        "Tàu lai": "", "Đại lý": "DAI LY B", "Tuyến luồng": "",
                    },
                    {
                        **common, "Ngày lịch": "2025-11-07", "STT": "59", "Tên tàu": "* SA LAN TU HANH",
                        "Hô hiệu": "", "DWT": "1350", "Chiều dài": "55.0", "Loại hàng hóa": "TÔN CUỘN 170",
                        "Vị trí neo đậu": "BP1", "Dự kiến đến VT": "10:00", "Thời gian rời VT": "11:30",
                        "Tàu lai": "", "Đại lý": "DAI LY B", "Tuyến luồng": "",
                    },
                ],
            )
            # 2) Tàu rời: hàng hóa NIL, Hô hiệu hợp lệ.
            write_csv(
                folder / "tau_roi.csv",
                ROI_COLS,
                [
                    {
                        **common, "Ngày lịch": "2025-11-07", "STT": "1", "Tên tàu": "EVER CHEER",
                        "Hô hiệu": "3ETC7", "DWT": "", "Chiều dài": "172.07", "Loại hàng hóa": "NIL",
                        "Vị trí neo đậu": "C.LAI 7", "Dự kiến rời SG": "13:00",
                        "Tàu lai": "TAN CANG A1", "Đại lý": "VICONSHIP", "Tuyến luồng": "SÀI GÒN - VŨNG TÀU",
                    }
                ],
            )
            # 3) Di chuyển: Hô hiệu giả 'KHONG', hàng hóa chỉ có chữ CONTAINER.
            write_csv(
                folder / "tau_di_chuyen.csv",
                DC_COLS,
                [
                    {
                        **common, "Ngày lịch": "2025-11-07", "STT": "1", "Tên tàu": "* XUONG NOI",
                        "Hô hiệu": "KHONG", "DWT": "7377", "Chiều dài": "100.0", "Loại hàng hóa": "CONTAINER",
                        "Vị trí neo đậu Từ": "H20", "Vị trí neo đậu Đến": "LONG SON", "Giờ dời": "03:00",
                        "Tàu lai": "", "Đại lý": "MTP", "Tuyến luồng": "CHUYÊN DỤNG LONG SƠN",
                    }
                ],
            )

            df = build_silver_dataframe(self.spark, f"file://{folder}", ROUTE_MAPPING)
            self.assertEqual(df.columns, SILVER_COLUMNS)
            rows = df.collect()
            self.assertEqual(len(rows), 5)

            # Kiểm tra tất cả event_key là duy nhất (bảo toàn cả cặp STT 57 vs 58 và cặp trùng hệt STT 58 vs 59).
            self.assertEqual(len({r["event_key"] for r in rows}), 5)

            by_key = {(r["activity_type"], r["source_stt"]): r for r in rows}
            r57 = by_key[("ARRIVAL", 57)]
            self.assertEqual(r57["vessel_name"], "SA LAN TU HANH")
            self.assertTrue(r57["is_marked_star"])
            self.assertIsNone(r57["call_sign"])
            self.assertIsNone(r57["leave_vt_ts"])
            self.assertEqual(r57["cargo_type"], "XANG MOGAS 95")
            self.assertEqual(r57["cargo_quantity"], 6884.0)
            self.assertEqual(r57["tug_count"], 2)
            self.assertEqual(r57["route_id"], "SONG_DINH")
            self.assertEqual(r57["route_name"], "Sông Dinh")
            self.assertFalse(r57["is_exact_duplicate"])

            r58 = by_key[("ARRIVAL", 58)]
            r59 = by_key[("ARRIVAL", 59)]
            self.assertEqual(r58["cargo_type"], "TON CUON")  # Đã bỏ dấu tiếng Việt
            self.assertEqual(r58["cargo_quantity"], 170.0)
            self.assertEqual(r58["route_id"], "UNKNOWN")
            self.assertFalse(r58["is_exact_duplicate"])
            self.assertTrue(r59["is_exact_duplicate"])  # Đánh dấu đúng bản sao trùng hệt nguồn

            r_roi = by_key[("DEPARTURE", 1)]
            self.assertIsNone(r_roi["dwt"])
            self.assertIsNone(r_roi["cargo_type"])
            self.assertIsNone(r_roi["cargo_quantity"])
            self.assertEqual(r_roi["anchorage_from"], "C.LAI 7")
            self.assertIsNone(r_roi["anchorage_to"])

            r_dc = by_key[("SHIFTING", 1)]
            self.assertIsNone(r_dc["call_sign"])  # KHONG -> NULL
            self.assertEqual(r_dc["cargo_type"], "CONTAINER")
            self.assertIsNone(r_dc["cargo_quantity"])
            self.assertEqual(r_dc["anchorage_from"], "H20")
            self.assertEqual(r_dc["anchorage_to"], "LONG SON")


if __name__ == "__main__":
    unittest.main()
