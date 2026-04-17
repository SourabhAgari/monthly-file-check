import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from unittest.mock import MagicMock, patch

from monthly_file_check.checker import VendorFileStatusChecker
from monthly_file_check.exceptions import ConfigNotFoundError, DeltaTableReadError
from monthly_file_check.models import CheckerInput, CheckResult


def _make_inputs(**overrides):
    base = dict(
        vendor="VirtaHealth",
        year_month="202504",
        email_type="Missing_Files",
        env="dev",
    )
    return CheckerInput(**{**base, **overrides})


def _make_spark_returning_files(file_names):
    """Return a SparkSession mock whose collect() yields file_name rows."""
    spark = MagicMock()
    row_mocks = []
    for name in file_names:
        r = MagicMock()
        r.__getitem__ = lambda self, k, _n=name: _n if k == "file_name" else None
        row_mocks.append(r)

    (
        spark.table.return_value
        .filter.return_value
        .filter.return_value
        .filter.return_value
        .select.return_value
        .collect.return_value
    ) = row_mocks
    # Also handle 3-filter chain in the actual implementation
    spark.table.return_value.filter.return_value.select.return_value.collect.return_value = row_mocks
    return spark


def _make_checker(
    spark=None,
    expected_prefixes=None,
    successful_files=None,
    email_service=None,
):
    inputs = _make_inputs()

    config_loader = MagicMock()
    config_loader.get_expected_file_names.return_value = (
        expected_prefixes if expected_prefixes is not None
        else ["OptumRx_Virta_Enrollment", "OptumRx_Virta_Outcomes"]
    )

    if email_service is None:
        email_service = MagicMock()

    checker = VendorFileStatusChecker(
        inputs=inputs,
        spark=spark or MagicMock(),
        config_loader=config_loader,
        email_service=email_service,
    )

    # Patch _get_successful_files so tests control which files are present
    if successful_files is not None:
        checker._get_successful_files = MagicMock(return_value=successful_files)

    return checker


class TestComputeMissingFiles(unittest.TestCase):
    """Unit tests for the pure matching logic — no Spark involved."""

    def test_no_missing_when_all_prefixes_matched(self):
        missing = VendorFileStatusChecker._compute_missing_files(
            expected_prefixes=["FileA", "FileB"],
            successful_files=["FileA_20250401.csv", "FileB_20250401.csv"],
        )
        self.assertEqual(missing, [])

    def test_all_missing_when_no_successful_files(self):
        missing = VendorFileStatusChecker._compute_missing_files(
            expected_prefixes=["FileA", "FileB"],
            successful_files=[],
        )
        self.assertEqual(set(missing), {"FileA", "FileB"})

    def test_partial_missing(self):
        missing = VendorFileStatusChecker._compute_missing_files(
            expected_prefixes=["FileA", "FileB", "FileC"],
            successful_files=["FileA_20250401.csv", "FileC_20250401.csv"],
        )
        self.assertEqual(missing, ["FileB"])

    def test_empty_expected_returns_empty(self):
        missing = VendorFileStatusChecker._compute_missing_files(
            expected_prefixes=[],
            successful_files=["FileA_20250401.csv"],
        )
        self.assertEqual(missing, [])

    def test_prefix_match_is_startswith(self):
        # "FileA" should match "FileA_Suffix_20250401.csv"
        missing = VendorFileStatusChecker._compute_missing_files(
            expected_prefixes=["OptumRx_Virta_Health_Enrollment"],
            successful_files=["OptumRx_Virta_Health_Enrollment_20250401.csv"],
        )
        self.assertEqual(missing, [])


class TestVendorFileStatusCheckerRun(unittest.TestCase):

    # -- all present ---------------------------------------------------------

    def test_run_returns_result_with_all_present(self):
        checker = _make_checker(
            expected_prefixes=["FileA", "FileB"],
            successful_files=["FileA_20250401.csv", "FileB_20250401.csv"],
        )
        result = checker.run()

        self.assertTrue(result.all_present)
        self.assertEqual(result.missing_files, [])
        self.assertEqual(set(result.present_files), {"FileA", "FileB"})

    def test_run_does_not_send_email_when_all_present(self):
        email_service = MagicMock()
        checker = _make_checker(
            expected_prefixes=["FileA"],
            successful_files=["FileA_20250401.csv"],
            email_service=email_service,
        )
        checker.run()

        email_service.send.assert_not_called()

    # -- files missing -------------------------------------------------------

    def test_run_returns_missing_files_in_result(self):
        checker = _make_checker(
            expected_prefixes=["FileA", "FileB"],
            successful_files=["FileA_20250401.csv"],  # FileB missing
        )
        result = checker.run()

        self.assertFalse(result.all_present)
        self.assertEqual(result.missing_files, ["FileB"])
        self.assertEqual(result.present_files, ["FileA"])

    def test_run_sends_email_when_files_missing(self):
        email_service = MagicMock()
        checker = _make_checker(
            expected_prefixes=["FileA", "FileB"],
            successful_files=[],
            email_service=email_service,
        )
        checker.run()

        email_service.send.assert_called_once()

    def test_run_sends_correct_email_args_for_non_calibrate(self):
        email_service = MagicMock()
        checker = _make_checker(
            expected_prefixes=["FileA"],
            successful_files=[],
            email_service=email_service,
        )
        checker.run()

        call_kwargs = email_service.send.call_args[1]
        # subject_args should be [year_month]
        self.assertEqual(call_kwargs["subject_args"], ["202504"])
        # body_args should be [year_month, html_list]
        self.assertEqual(call_kwargs["body_args"][0], "202504")
        self.assertIn("<li>", call_kwargs["body_args"][1])

    def test_run_sends_correct_email_args_for_calibrate_vendor(self):
        email_service = MagicMock()
        inputs = _make_inputs(vendor="Calibrate Health")
        checker = VendorFileStatusChecker(
            inputs=inputs,
            spark=MagicMock(),
            config_loader=MagicMock(
                get_expected_file_names=MagicMock(return_value=["Calibrate_File"])
            ),
            email_service=email_service,
        )
        checker._get_successful_files = MagicMock(return_value=[])
        checker.run()

        call_kwargs = email_service.send.call_args[1]
        # Calibrate uses MM-DD format, not year_month
        month_date = call_kwargs["subject_args"][0]
        import re
        self.assertRegex(month_date, r"^\d{2}-\d{2}$")

    # -- result metadata -----------------------------------------------------

    def test_result_contains_vendor_and_year_month(self):
        checker = _make_checker(
            expected_prefixes=["FileA"],
            successful_files=["FileA_20250401.csv"],
        )
        result = checker.run()

        self.assertEqual(result.vendor, "VirtaHealth")
        self.assertEqual(result.year_month, "202504")

    def test_result_checked_at_is_populated(self):
        checker = _make_checker(
            expected_prefixes=["FileA"],
            successful_files=["FileA_20250401.csv"],
        )
        result = checker.run()
        self.assertIsNotNone(result.checked_at)

    # -- error propagation ---------------------------------------------------

    def test_config_not_found_propagates(self):
        config_loader = MagicMock()
        config_loader.get_expected_file_names.side_effect = ConfigNotFoundError("no config")
        checker = VendorFileStatusChecker(
            inputs=_make_inputs(),
            spark=MagicMock(),
            config_loader=config_loader,
            email_service=MagicMock(),
        )
        with self.assertRaises(ConfigNotFoundError):
            checker.run()

    def test_delta_read_error_propagates(self):
        checker = _make_checker(
            expected_prefixes=["FileA"],
            successful_files=None,  # don't patch — let real method run
        )
        checker.spark.table.side_effect = RuntimeError("Delta unavailable")

        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(DeltaTableReadError):
                checker.run()

    def test_email_service_error_propagates(self):
        from monthly_file_check.exceptions import EmailServiceError
        email_service = MagicMock()
        email_service.send.side_effect = EmailServiceError("SMTP down")

        checker = _make_checker(
            expected_prefixes=["FileA"],
            successful_files=[],
            email_service=email_service,
        )
        with self.assertRaises(EmailServiceError):
            checker.run()


class TestGetSuccessfulFiles(unittest.TestCase):
    """Tests for the Delta table read inside _get_successful_files."""

    def _make_raw_checker(self, spark):
        inputs = _make_inputs()
        config_loader = MagicMock()
        config_loader.get_expected_file_names.return_value = ["FileA"]
        return VendorFileStatusChecker(
            inputs=inputs,
            spark=spark,
            config_loader=config_loader,
            email_service=MagicMock(),
        )

    def test_returns_file_names_from_successful_rows(self):
        row = MagicMock()
        row.__getitem__ = lambda self, k: "FileA_20250401.csv" if k == "file_name" else None

        spark = MagicMock()
        (
            spark.table.return_value
            .filter.return_value
            .select.return_value
            .collect.return_value
        ) = [row]

        checker = self._make_raw_checker(spark)
        result = checker._get_successful_files()

        self.assertEqual(result, ["FileA_20250401.csv"])

    def test_returns_empty_list_when_no_rows(self):
        spark = MagicMock()
        (
            spark.table.return_value
            .filter.return_value
            .select.return_value
            .collect.return_value
        ) = []

        checker = self._make_raw_checker(spark)
        result = checker._get_successful_files()
        self.assertEqual(result, [])

    def test_raises_delta_read_error_on_exception(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("cluster gone")

        checker = self._make_raw_checker(spark)
        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(DeltaTableReadError):
                checker._get_successful_files()


if __name__ == "__main__":
    unittest.main(verbosity=2)
