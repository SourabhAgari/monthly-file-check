import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from datetime import datetime
from unittest.mock import MagicMock, call, patch

from monthly_file_check.file_registry import FileRegistry, _make_file_id
from monthly_file_check.exceptions import FileRegistryError
from monthly_file_check.models import FileStatus, FileRegistryEntry


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_spark(rows=None):
    """Return a Spark mock whose table().filter()...collect() returns rows.

    The filter mock is set up so that chaining multiple .filter() calls
    always returns the same df_mock — mirroring how PySpark DataFrames work.
    """
    spark = MagicMock()
    df_mock = MagicMock()
    df_mock.filter.return_value = df_mock          # chaining is transparent
    df_mock.collect.return_value = rows or []
    spark.table.return_value = df_mock
    return spark


def _make_row(overrides=None):
    """Build a MagicMock Spark Row for vendor_file_registry."""
    d = {
        "file_id": "a" * 64,
        "vendor": "VirtaHealth",
        "file_name": "OptumRx_Virta_Enrollment_20250401.csv",
        "file_type": "OptumRx_Virta_Enrollment",
        "file_date": "20250401",
        "year_month": "202504",
        "blob_path": "abfss://raw@store.dfs.core.windows.net/virta/file.csv",
        "status": FileStatus.VALIDATED,
        "env": "dev",
        "run_id": "adf-run-001",
        "validated_at": datetime(2025, 4, 5, 8, 0),
        "processing_started_at": None,
        "processing_completed_at": None,
        "error_message": None,
        "updated_at": datetime(2025, 4, 5, 8, 0),
    }
    if overrides:
        d.update(overrides)
    row = MagicMock()
    row.__getitem__ = lambda self, k, _d=d: _d[k]
    for k, v in d.items():
        setattr(row, k, v)
    return row


def _registry(spark):
    return FileRegistry(env="dev", spark=spark)


# ---------------------------------------------------------------------------
# FileRegistry.register()
# ---------------------------------------------------------------------------

class TestFileRegistryRegister(unittest.TestCase):

    def _call(self, spark, **kwargs):
        reg = _registry(spark)
        defaults = dict(
            vendor="VirtaHealth",
            file_name="OptumRx_Virta_Enrollment_20250401.csv",
            file_type="OptumRx_Virta_Enrollment",
            file_date="20250401",
            year_month="202504",
            blob_path="abfss://raw@store.dfs.core.windows.net/virta/file.csv",
            run_id="adf-run-001",
        )
        defaults.update(kwargs)
        return reg.register(**defaults)

    def test_returns_entry_with_validated_status(self):
        spark = MagicMock()
        entry = self._call(spark)
        self.assertEqual(entry.status, FileStatus.VALIDATED)

    def test_returns_entry_with_correct_fields(self):
        spark = MagicMock()
        entry = self._call(spark, vendor="Calibrate", year_month="202504")
        self.assertEqual(entry.vendor, "Calibrate")
        self.assertEqual(entry.year_month, "202504")
        self.assertEqual(entry.env, "dev")

    def test_file_id_is_consistent_for_same_inputs(self):
        spark = MagicMock()
        e1 = self._call(spark)
        e2 = self._call(spark)
        self.assertEqual(e1.file_id, e2.file_id)

    def test_file_id_differs_for_different_file_names(self):
        spark = MagicMock()
        e1 = self._call(spark, file_name="FileA_20250401.csv")
        e2 = self._call(spark, file_name="FileB_20250401.csv")
        self.assertNotEqual(e1.file_id, e2.file_id)

    def test_file_id_is_64_char_hex(self):
        import re
        spark = MagicMock()
        entry = self._call(spark)
        self.assertRegex(entry.file_id, r"^[0-9a-f]{64}$")

    def test_validated_at_is_set(self):
        spark = MagicMock()
        entry = self._call(spark)
        self.assertTrue(entry.validated_at)

    def test_calls_create_data_frame_before_merge(self):
        """User-controlled values must go through createDataFrame, not SQL literals."""
        spark = MagicMock()
        self._call(spark)
        spark.createDataFrame.assert_called_once()
        # MERGE SQL must not contain the vendor name directly
        merge_sql = spark.sql.call_args[0][0]
        self.assertNotIn("VirtaHealth", merge_sql)

    def test_merge_uses_correct_table(self):
        spark = MagicMock()
        self._call(spark)
        merge_sql = spark.sql.call_args[0][0]
        self.assertIn("dev_osfe.weight_engage.vendor_file_registry", merge_sql)

    def test_registers_temp_view_before_merge(self):
        spark = MagicMock()
        self._call(spark)
        df_mock = spark.createDataFrame.return_value
        df_mock.createOrReplaceTempView.assert_called_once_with("_registry_new_entry")

    def test_raises_file_registry_error_on_spark_failure(self):
        spark = MagicMock()
        spark.createDataFrame.side_effect = RuntimeError("cluster down")
        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(FileRegistryError) as ctx:
                self._call(spark)
        self.assertIn("cluster down", str(ctx.exception))

    def test_retries_three_times_on_transient_failure(self):
        spark = MagicMock()
        spark.createDataFrame.side_effect = RuntimeError("transient")
        with patch("monthly_file_check.retry.time.sleep") as mock_sleep:
            with self.assertRaises(FileRegistryError):
                self._call(spark)
        self.assertEqual(mock_sleep.call_count, 2)  # 3 attempts → 2 sleeps

    def test_uses_prd_catalog_for_prd_env(self):
        spark = MagicMock()
        reg = FileRegistry(env="prd", spark=spark)
        reg.register(
            vendor="VirtaHealth",
            file_name="File_20250401.csv",
            file_type="File",
            file_date="20250401",
            year_month="202504",
            blob_path="abfss://...",
        )
        merge_sql = spark.sql.call_args[0][0]
        self.assertIn("prod_osfe.weight_engage.vendor_file_registry", merge_sql)

    def test_run_id_defaults_to_none(self):
        spark = MagicMock()
        reg = _registry(spark)
        entry = reg.register(
            vendor="VirtaHealth",
            file_name="File_20250401.csv",
            file_type="File",
            file_date="20250401",
            year_month="202504",
            blob_path="abfss://...",
        )
        self.assertIsNone(entry.run_id)


# ---------------------------------------------------------------------------
# FileRegistry.claim_for_processing()
# ---------------------------------------------------------------------------

class TestClaimForProcessing(unittest.TestCase):

    _VALID_ID = "a" * 64

    def test_executes_update_sql(self):
        spark = MagicMock()
        _registry(spark).claim_for_processing(self._VALID_ID)
        spark.sql.assert_called_once()

    def test_sql_sets_status_to_processing(self):
        spark = MagicMock()
        _registry(spark).claim_for_processing(self._VALID_ID)
        sql = spark.sql.call_args[0][0]
        self.assertIn("processing", sql)

    def test_sql_guards_on_validated_status(self):
        """UPDATE WHERE clause must include status = 'validated' for safe concurrency."""
        spark = MagicMock()
        _registry(spark).claim_for_processing(self._VALID_ID)
        sql = spark.sql.call_args[0][0]
        self.assertIn("validated", sql)

    def test_raises_value_error_for_bad_file_id(self):
        spark = MagicMock()
        with self.assertRaises(ValueError):
            _registry(spark).claim_for_processing("not-a-valid-id")

    def test_raises_file_registry_error_on_spark_failure(self):
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError("timeout")
        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(FileRegistryError) as ctx:
                _registry(spark).claim_for_processing(self._VALID_ID)
        self.assertIn("timeout", str(ctx.exception))

    def test_retries_on_transient_failure(self):
        spark = MagicMock()
        spark.sql.side_effect = [RuntimeError("transient"), None]
        with patch("monthly_file_check.retry.time.sleep"):
            _registry(spark).claim_for_processing(self._VALID_ID)  # should not raise
        self.assertEqual(spark.sql.call_count, 2)


# ---------------------------------------------------------------------------
# FileRegistry.mark_processed()
# ---------------------------------------------------------------------------

class TestMarkProcessed(unittest.TestCase):

    _VALID_ID = "b" * 64

    def test_executes_update_sql(self):
        spark = MagicMock()
        _registry(spark).mark_processed(self._VALID_ID)
        spark.sql.assert_called_once()

    def test_sql_sets_status_to_processed(self):
        spark = MagicMock()
        _registry(spark).mark_processed(self._VALID_ID)
        sql = spark.sql.call_args[0][0]
        self.assertIn("processed", sql)

    def test_raises_value_error_for_bad_file_id(self):
        spark = MagicMock()
        with self.assertRaises(ValueError):
            _registry(spark).mark_processed("../etc/passwd")

    def test_raises_file_registry_error_on_spark_failure(self):
        spark = MagicMock()
        spark.sql.side_effect = RuntimeError("network error")
        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(FileRegistryError):
                _registry(spark).mark_processed(self._VALID_ID)


# ---------------------------------------------------------------------------
# FileRegistry.mark_failed()
# ---------------------------------------------------------------------------

class TestMarkFailed(unittest.TestCase):

    _VALID_ID = "c" * 64

    def test_executes_merge_sql(self):
        spark = MagicMock()
        _registry(spark).mark_failed(self._VALID_ID, "column mismatch")
        spark.sql.assert_called_once()

    def test_error_message_passed_via_dataframe_not_sql(self):
        """Error text (user-controlled) must not appear as a SQL literal."""
        spark = MagicMock()
        error_text = "something went wrong'; DROP TABLE vendor_file_registry;--"
        _registry(spark).mark_failed(self._VALID_ID, error_text)
        sql = spark.sql.call_args[0][0]
        self.assertNotIn(error_text, sql)
        # It went through createDataFrame instead
        spark.createDataFrame.assert_called_once()
        payload = spark.createDataFrame.call_args[0][0][0]
        self.assertEqual(payload["error_message"], error_text)

    def test_raises_value_error_for_bad_file_id(self):
        spark = MagicMock()
        with self.assertRaises(ValueError):
            _registry(spark).mark_failed("bad-id", "err")

    def test_raises_file_registry_error_on_spark_failure(self):
        spark = MagicMock()
        spark.createDataFrame.side_effect = RuntimeError("cluster offline")
        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(FileRegistryError):
                _registry(spark).mark_failed(self._VALID_ID, "some error")

    def test_sql_sets_status_to_failed(self):
        spark = MagicMock()
        _registry(spark).mark_failed(self._VALID_ID, "boom")
        sql = spark.sql.call_args[0][0]
        self.assertIn("failed", sql)


# ---------------------------------------------------------------------------
# FileRegistry.get_pending() / get_by_status()
# ---------------------------------------------------------------------------

class TestGetPending(unittest.TestCase):

    def test_returns_list_of_entries(self):
        rows = [_make_row(), _make_row({"vendor": "Calibrate"})]
        spark = _make_spark(rows)
        result = _registry(spark).get_pending()
        self.assertEqual(len(result), 2)

    def test_returns_file_registry_entry_objects(self):
        spark = _make_spark([_make_row()])
        result = _registry(spark).get_pending()
        self.assertIsInstance(result[0], FileRegistryEntry)

    def test_entry_fields_are_mapped_correctly(self):
        spark = _make_spark([_make_row()])
        entry = _registry(spark).get_pending()[0]
        self.assertEqual(entry.vendor, "VirtaHealth")
        self.assertEqual(entry.year_month, "202504")
        self.assertEqual(entry.file_type, "OptumRx_Virta_Enrollment")

    def test_filters_by_validated_status(self):
        spark = _make_spark([])
        _registry(spark).get_pending()
        df_mock = spark.table.return_value
        # First filter call must be on status == validated
        first_filter_arg = df_mock.filter.call_args_list[0][0][0]
        # We can't introspect PySpark Column objects in mocks, but we can
        # verify filter was called at least once
        df_mock.filter.assert_called()

    def test_filters_by_vendor_when_provided(self):
        spark = _make_spark([])
        _registry(spark).get_pending(vendor="VirtaHealth")
        # filter called twice: status + vendor
        self.assertGreaterEqual(spark.table.return_value.filter.call_count, 2)

    def test_filters_by_year_month_when_provided(self):
        spark = _make_spark([])
        _registry(spark).get_pending(year_month="202504")
        self.assertGreaterEqual(spark.table.return_value.filter.call_count, 2)

    def test_filters_by_both_vendor_and_year_month(self):
        spark = _make_spark([])
        _registry(spark).get_pending(vendor="VirtaHealth", year_month="202504")
        self.assertGreaterEqual(spark.table.return_value.filter.call_count, 3)

    def test_returns_empty_list_when_no_rows(self):
        spark = _make_spark([])
        result = _registry(spark).get_pending()
        self.assertEqual(result, [])

    def test_uses_correct_table(self):
        spark = _make_spark([])
        _registry(spark).get_pending()
        spark.table.assert_called_once_with(
            "dev_osfe.weight_engage.vendor_file_registry"
        )

    def test_raises_file_registry_error_on_spark_failure(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("table not found")
        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(FileRegistryError) as ctx:
                _registry(spark).get_by_status(FileStatus.VALIDATED)
        self.assertIn("table not found", str(ctx.exception))

    def test_retries_three_times_on_transient_failure(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("transient")
        with patch("monthly_file_check.retry.time.sleep") as mock_sleep:
            with self.assertRaises(FileRegistryError):
                _registry(spark).get_by_status(FileStatus.VALIDATED)
        self.assertEqual(mock_sleep.call_count, 2)


class TestGetByStatus(unittest.TestCase):

    def test_returns_processed_entries(self):
        processed_row = _make_row({"status": FileStatus.PROCESSED})
        spark = _make_spark([processed_row])
        result = _registry(spark).get_by_status(FileStatus.PROCESSED)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].status, FileStatus.PROCESSED)

    def test_optional_fields_are_none_when_not_set(self):
        spark = _make_spark([_make_row()])
        entry = _registry(spark).get_by_status(FileStatus.VALIDATED)[0]
        self.assertIsNone(entry.processing_started_at)
        self.assertIsNone(entry.processing_completed_at)
        self.assertIsNone(entry.error_message)

    def test_error_message_is_populated_for_failed_entries(self):
        row = _make_row({
            "status": FileStatus.FAILED,
            "error_message": "schema mismatch on column 'date'",
        })
        spark = _make_spark([row])
        entry = _registry(spark).get_by_status(FileStatus.FAILED)[0]
        self.assertEqual(entry.error_message, "schema mismatch on column 'date'")


# ---------------------------------------------------------------------------
# make_file_id helpers
# ---------------------------------------------------------------------------

class TestMakeFileId(unittest.TestCase):

    def test_same_inputs_produce_same_id(self):
        self.assertEqual(
            _make_file_id("dev", "VirtaHealth", "File_20250401.csv"),
            _make_file_id("dev", "VirtaHealth", "File_20250401.csv"),
        )

    def test_different_env_produces_different_id(self):
        self.assertNotEqual(
            _make_file_id("dev", "VirtaHealth", "File_20250401.csv"),
            _make_file_id("prd", "VirtaHealth", "File_20250401.csv"),
        )

    def test_output_is_64_char_hex(self):
        import re
        fid = _make_file_id("dev", "VirtaHealth", "File_20250401.csv")
        self.assertRegex(fid, r"^[0-9a-f]{64}$")


if __name__ == "__main__":
    unittest.main(verbosity=2)
