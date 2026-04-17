import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from unittest.mock import MagicMock, patch, call

from monthly_file_check.config_loader import DeltaConfigLoader
from monthly_file_check.exceptions import ConfigNotFoundError, DeltaTableReadError


def _make_spark_with_rows(rows):
    """rows: list of dicts, each dict becomes one Spark Row mock."""
    spark = MagicMock()
    row_mocks = []
    for d in rows:
        r = MagicMock()
        r.__getitem__ = lambda self, k, _d=d: _d[k]
        for k, v in d.items():
            setattr(r, k, v)
        row_mocks.append(r)

    (
        spark.table.return_value
        .filter.return_value
        .select.return_value
        .collect.return_value
    ) = row_mocks
    return spark


class TestDeltaConfigLoader(unittest.TestCase):

    def _loader(self, spark):
        return DeltaConfigLoader(env="dev", spark=spark)

    # -- happy path ----------------------------------------------------------

    def test_returns_file_names_list(self):
        file_names = ["OptumRx_Virta_Enrollment", "OptumRx_Virta_Outcomes"]
        spark = _make_spark_with_rows([{"file_names": file_names}])
        loader = self._loader(spark)

        result = loader.get_expected_file_names("VirtaHealth")

        self.assertEqual(result, file_names)

    def test_uses_correct_table_for_dev(self):
        spark = _make_spark_with_rows([{"file_names": ["FileA"]}])
        loader = self._loader(spark)
        loader.get_expected_file_names("VirtaHealth")

        spark.table.assert_called_once_with(
            "dev_osfe.weight_engage.vendor_file_configs"
        )

    def test_uses_correct_table_for_prd(self):
        spark = _make_spark_with_rows([{"file_names": ["FileA"]}])
        loader = DeltaConfigLoader(env="prd", spark=spark)
        loader.get_expected_file_names("VirtaHealth")

        spark.table.assert_called_once_with(
            "prod_osfe.weight_engage.vendor_file_configs"
        )

    def test_filters_by_vendor(self):
        spark = _make_spark_with_rows([{"file_names": ["FileA"]}])
        loader = self._loader(spark)
        loader.get_expected_file_names("VirtaHealth")

        # Verify filter was called (exact column expression is handled by Spark internals)
        spark.table.return_value.filter.assert_called_once()

    # -- not found -----------------------------------------------------------

    def test_raises_config_not_found_when_no_rows(self):
        spark = _make_spark_with_rows([])  # empty result
        loader = self._loader(spark)

        with self.assertRaises(ConfigNotFoundError) as ctx:
            loader.get_expected_file_names("UnknownVendor")
        self.assertIn("UnknownVendor", str(ctx.exception))

    def test_raises_config_not_found_when_file_names_empty(self):
        spark = _make_spark_with_rows([{"file_names": []}])
        loader = self._loader(spark)

        with self.assertRaises(ConfigNotFoundError):
            loader.get_expected_file_names("VirtaHealth")

    def test_raises_config_not_found_when_file_names_none(self):
        spark = _make_spark_with_rows([{"file_names": None}])
        loader = self._loader(spark)

        with self.assertRaises(ConfigNotFoundError):
            loader.get_expected_file_names("VirtaHealth")

    # -- Delta read errors ---------------------------------------------------

    def test_raises_delta_table_read_error_on_spark_exception(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("cluster not running")
        loader = self._loader(spark)

        with self.assertRaises(DeltaTableReadError) as ctx:
            # Disable sleep so test runs fast (retry still fires 3x)
            with patch("monthly_file_check.retry.time.sleep"):
                loader.get_expected_file_names("VirtaHealth")

        self.assertIn("cluster not running", str(ctx.exception))

    def test_retries_three_times_before_raising(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("transient")
        loader = self._loader(spark)

        with patch("monthly_file_check.retry.time.sleep") as mock_sleep:
            with self.assertRaises(DeltaTableReadError):
                loader.get_expected_file_names("VirtaHealth")

        # 3 attempts → 2 sleeps (no sleep after final attempt)
        self.assertEqual(mock_sleep.call_count, 2)

    def test_succeeds_on_second_attempt_after_transient_failure(self):
        file_names = ["FileA"]
        spark = MagicMock()
        row = MagicMock()
        row.__getitem__ = lambda self, k: file_names if k == "file_names" else None

        collect_mock = (
            spark.table.return_value
            .filter.return_value
            .select.return_value
            .collect
        )
        collect_mock.side_effect = [RuntimeError("transient"), [row]]

        loader = self._loader(spark)
        with patch("monthly_file_check.retry.time.sleep"):
            result = loader.get_expected_file_names("VirtaHealth")

        self.assertEqual(result, file_names)


class TestGetAllVendors(unittest.TestCase):
    """Tests for the get_all_vendors() bulk loader used by the notebook loop."""

    def _loader(self, spark):
        return DeltaConfigLoader(env="dev", spark=spark)

    def _make_spark_with_vendor_rows(self, rows):
        """rows: list of dicts with vendor, email_type, escalation_email_type keys."""
        spark = MagicMock()
        row_mocks = []
        for d in rows:
            r = MagicMock()
            r.__getitem__ = lambda self, k, _d=d: _d[k]
            for k, v in d.items():
                setattr(r, k, v)
            row_mocks.append(r)

        (
            spark.table.return_value
            .select.return_value
            .distinct.return_value
            .collect.return_value
        ) = row_mocks
        return spark

    def _vendor_row(self, vendor="VirtaHealth",
                    email_type="Missing_Files",
                    escalation_email_type="Missing_Files_Escalation"):
        return {"vendor": vendor,
                "email_type": email_type,
                "escalation_email_type": escalation_email_type}

    # -- happy path ----------------------------------------------------------

    def test_returns_list_of_3_tuples(self):
        spark = self._make_spark_with_vendor_rows([
            self._vendor_row("VirtaHealth", "Missing_Files", "Missing_Files_Escalation"),
            self._vendor_row("Calibrate",   "Calibrate_Missing", "Calibrate_Missing_Escalation"),
        ])
        loader = self._loader(spark)
        result = loader.get_all_vendors()

        self.assertEqual(len(result), 2)
        self.assertIn(("VirtaHealth", "Missing_Files", "Missing_Files_Escalation"), result)
        self.assertIn(("Calibrate", "Calibrate_Missing", "Calibrate_Missing_Escalation"), result)

    def test_escalation_email_type_is_third_element(self):
        spark = self._make_spark_with_vendor_rows([
            self._vendor_row("VirtaHealth", "Missing_Files", "Missing_Files_Escalation"),
        ])
        loader = self._loader(spark)
        vendor, first_type, escalation_type = loader.get_all_vendors()[0]

        self.assertEqual(first_type, "Missing_Files")
        self.assertEqual(escalation_type, "Missing_Files_Escalation")

    def test_single_vendor_returns_single_3_tuple(self):
        spark = self._make_spark_with_vendor_rows([self._vendor_row()])
        loader = self._loader(spark)
        result = loader.get_all_vendors()

        self.assertEqual(result, [("VirtaHealth", "Missing_Files", "Missing_Files_Escalation")])

    def test_uses_distinct_to_deduplicate(self):
        spark = self._make_spark_with_vendor_rows([self._vendor_row()])
        loader = self._loader(spark)
        loader.get_all_vendors()

        spark.table.return_value.select.return_value.distinct.assert_called_once()

    def test_selects_all_three_columns(self):
        spark = self._make_spark_with_vendor_rows([self._vendor_row()])
        loader = self._loader(spark)
        loader.get_all_vendors()

        spark.table.return_value.select.assert_called_once_with(
            "vendor", "email_type", "escalation_email_type"
        )

    # -- not found -----------------------------------------------------------

    def test_raises_config_not_found_when_table_empty(self):
        spark = self._make_spark_with_vendor_rows([])
        loader = self._loader(spark)

        with self.assertRaises(ConfigNotFoundError):
            loader.get_all_vendors()

    # -- Delta errors --------------------------------------------------------

    def test_raises_delta_table_read_error_on_spark_exception(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("cluster down")
        loader = self._loader(spark)

        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(DeltaTableReadError) as ctx:
                loader.get_all_vendors()

        self.assertIn("cluster down", str(ctx.exception))

    def test_retries_on_transient_failure(self):
        vendor_row = MagicMock()
        vendor_row.__getitem__ = lambda self, k: "VirtaHealth" if k == "vendor" else "Missing_Files"

        spark = MagicMock()
        collect_mock = (
            spark.table.return_value
            .select.return_value
            .distinct.return_value
            .collect
        )
        collect_mock.side_effect = [RuntimeError("transient"), [vendor_row]]

        loader = self._loader(spark)
        with patch("monthly_file_check.retry.time.sleep"):
            result = loader.get_all_vendors()

        self.assertEqual(len(result), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
