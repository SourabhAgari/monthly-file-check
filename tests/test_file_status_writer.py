import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from unittest.mock import MagicMock, patch

from monthly_file_check.exceptions import FileStatusWriteError
from monthly_file_check.file_scanner import ScannedFile
from monthly_file_check.file_status_writer import FileStatusWriter, _make_id
from monthly_file_check.file_validator import ValidationResult


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_spark(sql_side_effect=None) -> MagicMock:
    spark = MagicMock()
    if sql_side_effect:
        spark.sql.side_effect = sql_side_effect
    return spark


def _make_writer(spark=None) -> FileStatusWriter:
    return FileStatusWriter(env="dev", spark=spark or _make_spark())


def _scanned(file_name="VirtaHealth_Enrollment_20250501.csv", vendor="VirtaHealth") -> ScannedFile:
    return ScannedFile(
        vendor=vendor,
        file_name=file_name,
        file_path=f"abfss://vendor-files@storage.dfs.core.windows.net/{vendor}/{file_name}",
        size=1024,
        year_month="202505",
    )


def _success(file_name="VirtaHealth_Enrollment_20250501.csv") -> ValidationResult:
    return ValidationResult(file_name=file_name, status="Success")


def _failure(file_name="VirtaHealth_Enrollment_20250501.csv", reason="empty") -> ValidationResult:
    return ValidationResult(file_name=file_name, status="Failure", reason=reason)


# ---------------------------------------------------------------------------
# _make_id tests
# ---------------------------------------------------------------------------

class TestMakeId(unittest.TestCase):

    def test_returns_64_char_hex_string(self):
        result = _make_id("dev", "VirtaHealth", "file.csv")
        self.assertEqual(len(result), 64)
        self.assertRegex(result, r"^[0-9a-f]{64}$")

    def test_is_deterministic(self):
        self.assertEqual(
            _make_id("dev", "VirtaHealth", "file.csv"),
            _make_id("dev", "VirtaHealth", "file.csv"),
        )

    def test_differs_by_env(self):
        self.assertNotEqual(
            _make_id("dev", "VirtaHealth", "file.csv"),
            _make_id("prd", "VirtaHealth", "file.csv"),
        )

    def test_differs_by_vendor(self):
        self.assertNotEqual(
            _make_id("dev", "VirtaHealth", "file.csv"),
            _make_id("dev", "Calibrate", "file.csv"),
        )

    def test_differs_by_file_name(self):
        self.assertNotEqual(
            _make_id("dev", "VirtaHealth", "file_20250501.csv"),
            _make_id("dev", "VirtaHealth", "file_20250601.csv"),
        )


# ---------------------------------------------------------------------------
# FileStatusWriter.write() tests
# ---------------------------------------------------------------------------

class TestFileStatusWriterWrite(unittest.TestCase):

    def test_calls_create_dataframe_and_sql_merge(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([(_scanned(), _success())])

        spark.createDataFrame.assert_called_once()
        spark.sql.assert_called_once()
        self.assertIn("MERGE INTO", spark.sql.call_args[0][0])

    def test_write_is_noop_when_results_empty(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([])

        spark.createDataFrame.assert_not_called()
        spark.sql.assert_not_called()

    def test_writes_success_row(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([(_scanned(), _success())])

        rows = spark.createDataFrame.call_args[0][0]
        self.assertEqual(rows[0]["status"], "Success")

    def test_writes_failure_row(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([(_scanned(), _failure())])

        rows = spark.createDataFrame.call_args[0][0]
        self.assertEqual(rows[0]["status"], "Failure")

    def test_writes_two_rows_for_same_vendor_same_month(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([
            (_scanned("Calibrate_Weight_20250501.csv", "Calibrate"),    _success("Calibrate_Weight_20250501.csv")),
            (_scanned("Calibrate_Activity_20250501.csv", "Calibrate"),  _success("Calibrate_Activity_20250501.csv")),
        ])

        rows = spark.createDataFrame.call_args[0][0]
        self.assertEqual(len(rows), 2)

    def test_two_rows_have_distinct_ids(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([
            (_scanned("Calibrate_Weight_20250501.csv", "Calibrate"),    _success("Calibrate_Weight_20250501.csv")),
            (_scanned("Calibrate_Activity_20250501.csv", "Calibrate"),  _success("Calibrate_Activity_20250501.csv")),
        ])
        rows = spark.createDataFrame.call_args[0][0]
        ids = [r["id"] for r in rows]
        self.assertEqual(len(set(ids)), 2)

    def test_row_carries_correct_vendor_and_year_month(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([(_scanned(), _success())])

        row = spark.createDataFrame.call_args[0][0][0]
        self.assertEqual(row["vendor"], "VirtaHealth")
        self.assertEqual(row["year_month"], "202505")
        self.assertEqual(row["file_name"], "VirtaHealth_Enrollment_20250501.csv")

    def test_run_id_is_included_in_row(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([(_scanned(), _success())], run_id="run_abc123")

        row = spark.createDataFrame.call_args[0][0][0]
        self.assertEqual(row["run_id"], "run_abc123")

    def test_raises_file_status_write_error_on_delta_failure(self):
        spark = _make_spark(sql_side_effect=Exception("Delta unavailable"))
        writer = _make_writer(spark)

        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(FileStatusWriteError):
                writer.write([(_scanned(), _success())])

    def test_merge_targets_correct_table(self):
        spark = _make_spark()
        writer = _make_writer(spark)
        writer.write([(_scanned(), _success())])

        sql = spark.sql.call_args[0][0]
        self.assertIn("dev_osfe.weight_engage.vendor_file_status", sql)


if __name__ == "__main__":
    unittest.main(verbosity=2)
