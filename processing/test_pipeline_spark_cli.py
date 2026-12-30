from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from governance.catalog.spark_session import get_spark
from pipeline import invoke, parse_cli, spark_operation
from processing.bronze_to_silver.transforms import clean_text


class SparkCliBoundaryTests(unittest.TestCase):
    def test_gold_checks_the_effective_snapshot_option_before_starting_spark(self):
        with TemporaryDirectory() as directory:
            protected = Path(directory) / "protected"
            protected.mkdir()
            marker = protected / "keep.txt"
            marker.write_text("keep", encoding="utf-8")
            args, remainder = parse_cli(["gold.main", "--", "--snapshot-dir", str(Path(directory) / "fresh"),
                                         f"--snapshot-dir={protected}"])
            with patch("processing.silver_to_gold.job.get_spark", side_effect=AssertionError("Spark started")):
                with self.assertRaisesRegex(ValueError, "thư mục snapshot"):
                    invoke(args, remainder)
            self.assertEqual(marker.read_text(encoding="utf-8"), "keep")

    def test_clean_text_uses_requested_delta_version(self):
        spark = get_spark("FunctionCLIVersionTest", local=True)
        spark.sparkContext.setLogLevel("ERROR")
        try:
            with TemporaryDirectory() as directory:
                table = (Path(directory) / "fixture.delta").as_uri()
                spark.createDataFrame([("  original  ",)], ["name"]).write.format("delta").save(table)
                spark.createDataFrame([("  replaced  ",)], ["name"]).write.format("delta").mode("overwrite").save(table)
                args, _ = parse_cli(["clean_text", "--input", table, "--column", "name", "--silver-version", "0"])
                result = spark_operation(args, clean_text, {}, spark)
                self.assertEqual(result.first()["name"], "original")
        finally:
            spark.stop()
