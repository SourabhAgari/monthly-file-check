import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from unittest.mock import MagicMock

from monthly_file_check.file_validator import FileValidator, ValidationResult, _infer_format


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_spark(row_count: int = 1, read_side_effect=None) -> MagicMock:
    """Return a SparkSession mock whose read chain returns row_count rows."""
    spark = MagicMock()
    if read_side_effect:
        spark.read.option.return_value.format.return_value.load.side_effect = read_side_effect
    else:
        (
            spark.read
            .option.return_value
            .format.return_value
            .load.return_value
            .limit.return_value
            .count.return_value
        ) = row_count
    return spark


def _make_validator(spark=None) -> FileValidator:
    return FileValidator(spark=spark or _make_spark())


_FILE_PATH = "abfss://vendor-files@osfedevuscstorage.dfs.core.windows.net/VirtaHealth/VirtaHealth_Enrollment_20250501.csv"


# ---------------------------------------------------------------------------
# Unit tests for _infer_format
# ---------------------------------------------------------------------------

class TestInferFormat(unittest.TestCase):

    def test_csv_extension(self):
        self.assertEqual(_infer_format("file.csv"), "csv")

    def test_parquet_extension(self):
        self.assertEqual(_infer_format("file.parquet"), "parquet")

    def test_json_extension(self):
        self.assertEqual(_infer_format("file.json"), "json")

    def test_unknown_extension_defaults_to_csv(self):
        self.assertEqual(_infer_format("file.xlsx"), "csv")

    def test_no_extension_defaults_to_csv(self):
        self.assertEqual(_infer_format("filename_no_ext"), "csv")

    def test_case_insensitive(self):
        self.assertEqual(_infer_format("file.CSV"), "csv")
        self.assertEqual(_infer_format("file.PARQUET"), "parquet")


# ---------------------------------------------------------------------------
# FileValidator.validate() tests
# ---------------------------------------------------------------------------

class TestFileValidatorValidate(unittest.TestCase):

    # -- success path --------------------------------------------------------

    def test_returns_success_for_valid_file(self):
        validator = _make_validator(_make_spark(row_count=1))
        result = validator.validate(
            file_name="VirtaHealth_Enrollment_20250501.csv",
            file_path=_FILE_PATH,
            size=10240,
        )
        self.assertTrue(result.is_success)
        self.assertEqual(result.status, "Success")
        self.assertIsNone(result.reason)

    def test_result_carries_correct_file_name(self):
        validator = _make_validator()
        result = validator.validate("myfile.csv", _FILE_PATH, size=500)
        self.assertEqual(result.file_name, "myfile.csv")

    # -- failure: empty file -------------------------------------------------

    def test_returns_failure_when_size_is_zero(self):
        validator = _make_validator()
        result = validator.validate("VirtaHealth_Enrollment_20250501.csv", _FILE_PATH, size=0)
        self.assertFalse(result.is_success)
        self.assertIn("empty", result.reason.lower())

    def test_does_not_call_spark_when_size_is_zero(self):
        spark = _make_spark()
        validator = FileValidator(spark=spark)
        validator.validate("file.csv", _FILE_PATH, size=0)
        spark.read.option.assert_not_called()

    # -- failure: spark cannot read ------------------------------------------

    def test_returns_failure_when_spark_raises(self):
        validator = _make_validator(_make_spark(read_side_effect=Exception("corrupt file")))
        result = validator.validate("bad.csv", _FILE_PATH, size=100)
        self.assertFalse(result.is_success)
        self.assertIn("Spark could not read", result.reason)

    def test_failure_reason_includes_exception_message(self):
        validator = _make_validator(_make_spark(read_side_effect=Exception("schema mismatch")))
        result = validator.validate("bad.csv", _FILE_PATH, size=100)
        self.assertIn("schema mismatch", result.reason)

    # -- failure: zero rows --------------------------------------------------

    def test_returns_failure_when_file_has_no_data_rows(self):
        validator = _make_validator(_make_spark(row_count=0))
        result = validator.validate("empty_rows.csv", _FILE_PATH, size=100)
        self.assertFalse(result.is_success)
        self.assertIn("no data rows", result.reason)

    # -- format inference used correctly -------------------------------------

    def test_uses_parquet_format_for_parquet_file(self):
        spark = _make_spark(row_count=1)
        validator = FileValidator(spark=spark)
        validator.validate("data.parquet", _FILE_PATH, size=2048)
        spark.read.option.return_value.format.assert_called_once_with("parquet")

    def test_uses_csv_format_for_csv_file(self):
        spark = _make_spark(row_count=1)
        validator = FileValidator(spark=spark)
        validator.validate("data.csv", _FILE_PATH, size=2048)
        spark.read.option.return_value.format.assert_called_once_with("csv")

    def test_uses_csv_format_for_unknown_extension(self):
        spark = _make_spark(row_count=1)
        validator = FileValidator(spark=spark)
        validator.validate("data.txt", _FILE_PATH, size=2048)
        spark.read.option.return_value.format.assert_called_once_with("csv")


if __name__ == "__main__":
    unittest.main(verbosity=2)
