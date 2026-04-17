import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from unittest.mock import MagicMock

from monthly_file_check.exceptions import FileScanError
from monthly_file_check.file_scanner import (
    ScannedFile,
    VendorFileScanner,
    _date_matches,
    _is_not_found,
    _prefix_matches,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_entry(name: str, size: int = 1024) -> MagicMock:
    """Simulate a Databricks FileInfo object returned by dbutils.fs.ls()."""
    entry = MagicMock()
    entry.name = name
    entry.path = f"abfss://vendor-files@storage.dfs.core.windows.net/VirtaHealth/{name}"
    entry.size = size
    return entry


def _make_scanner(ls_return=None, ls_side_effect=None) -> VendorFileScanner:
    dbutils = MagicMock()
    if ls_side_effect:
        dbutils.fs.ls.side_effect = ls_side_effect
    else:
        dbutils.fs.ls.return_value = ls_return or []
    return VendorFileScanner(env="dev", dbutils=dbutils)


_SCAN_KWARGS = dict(
    vendor="VirtaHealth",
    year_month="202505",
    expected_prefixes=["VirtaHealth_Enrollment"],
    blob_container="vendor-files",
    blob_folder="VirtaHealth/",
)


# ---------------------------------------------------------------------------
# Unit tests for pure helper functions
# ---------------------------------------------------------------------------

class TestDateMatches(unittest.TestCase):

    def test_returns_true_when_date_starts_with_year_month(self):
        self.assertTrue(_date_matches("VirtaHealth_Enrollment_20250501.csv", "202505"))

    def test_returns_false_when_date_is_different_month(self):
        self.assertFalse(_date_matches("VirtaHealth_Enrollment_20250401.csv", "202505"))

    def test_returns_false_when_no_8digit_sequence(self):
        self.assertFalse(_date_matches("VirtaHealth_Enrollment.csv", "202505"))

    def test_returns_false_when_filename_is_empty(self):
        self.assertFalse(_date_matches("", "202505"))


class TestPrefixMatches(unittest.TestCase):

    def test_returns_true_when_file_starts_with_prefix(self):
        self.assertTrue(_prefix_matches("VirtaHealth_Enrollment_20250501.csv", ["VirtaHealth_Enrollment"]))

    def test_returns_true_when_one_of_multiple_prefixes_matches(self):
        self.assertTrue(_prefix_matches("Calibrate_Weight_20250501.csv", ["VirtaHealth_Enrollment", "Calibrate_Weight"]))

    def test_returns_false_when_no_prefix_matches(self):
        self.assertFalse(_prefix_matches("Unknown_File_20250501.csv", ["VirtaHealth_Enrollment"]))

    def test_returns_false_for_empty_prefix_list(self):
        self.assertFalse(_prefix_matches("VirtaHealth_Enrollment_20250501.csv", []))


class TestIsNotFound(unittest.TestCase):

    def test_returns_true_for_file_not_found_exception(self):
        self.assertTrue(_is_not_found("java.io.FileNotFoundException: path does not exist"))

    def test_returns_true_for_path_not_found(self):
        self.assertTrue(_is_not_found("PathNotFound: container/folder"))

    def test_returns_true_for_blob_not_found(self):
        self.assertTrue(_is_not_found("BlobNotFound"))

    def test_returns_true_for_does_not_exist(self):
        self.assertTrue(_is_not_found("The specified resource does not exist"))

    def test_returns_false_for_permission_error(self):
        self.assertFalse(_is_not_found("AuthorizationFailure: access denied"))


# ---------------------------------------------------------------------------
# VendorFileScanner.scan() tests
# ---------------------------------------------------------------------------

class TestVendorFileScannerScan(unittest.TestCase):

    def test_returns_matching_file(self):
        scanner = _make_scanner([_make_entry("VirtaHealth_Enrollment_20250501.csv")])
        result = scanner.scan(**_SCAN_KWARGS)

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].file_name, "VirtaHealth_Enrollment_20250501.csv")
        self.assertEqual(result[0].vendor, "VirtaHealth")
        self.assertEqual(result[0].year_month, "202505")

    def test_returns_empty_when_folder_not_found(self):
        scanner = _make_scanner(ls_side_effect=Exception("PathNotFound: folder missing"))
        result = scanner.scan(**_SCAN_KWARGS)
        self.assertEqual(result, [])

    def test_returns_empty_when_folder_has_no_files(self):
        scanner = _make_scanner([])
        result = scanner.scan(**_SCAN_KWARGS)
        self.assertEqual(result, [])

    def test_filters_out_files_from_wrong_month(self):
        scanner = _make_scanner([
            _make_entry("VirtaHealth_Enrollment_20250401.csv"),  # April — wrong month
            _make_entry("VirtaHealth_Enrollment_20250501.csv"),  # May — correct
        ])
        result = scanner.scan(**_SCAN_KWARGS)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].file_name, "VirtaHealth_Enrollment_20250501.csv")

    def test_filters_out_files_not_matching_any_prefix(self):
        scanner = _make_scanner([
            _make_entry("Unknown_File_20250501.csv"),
            _make_entry("VirtaHealth_Enrollment_20250501.csv"),
        ])
        result = scanner.scan(**_SCAN_KWARGS)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].file_name, "VirtaHealth_Enrollment_20250501.csv")

    def test_skips_subdirectories(self):
        directory = _make_entry("subdir/")
        directory.name = "subdir/"
        scanner = _make_scanner([
            directory,
            _make_entry("VirtaHealth_Enrollment_20250501.csv"),
        ])
        result = scanner.scan(**_SCAN_KWARGS)
        self.assertEqual(len(result), 1)

    def test_returns_multiple_matching_files(self):
        scanner = _make_scanner([
            _make_entry("VirtaHealth_Enrollment_20250501.csv"),
            _make_entry("VirtaHealth_Enrollment_20250502.csv"),
        ])
        result = scanner.scan(
            vendor="VirtaHealth",
            year_month="202505",
            expected_prefixes=["VirtaHealth_Enrollment"],
            blob_container="vendor-files",
            blob_folder="VirtaHealth/",
        )
        self.assertEqual(len(result), 2)

    def test_returns_partial_match_when_some_prefixes_missing(self):
        scanner = _make_scanner([
            _make_entry("Calibrate_Weight_20250501.csv"),
            # Calibrate_Activity is missing
        ])
        result = scanner.scan(
            vendor="Calibrate",
            year_month="202505",
            expected_prefixes=["Calibrate_Weight", "Calibrate_Activity"],
            blob_container="vendor-files",
            blob_folder="Calibrate/",
        )
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0].file_name, "Calibrate_Weight_20250501.csv")

    def test_raises_file_scan_error_on_unexpected_blob_error(self):
        scanner = _make_scanner(ls_side_effect=Exception("AuthorizationFailure: access denied"))
        with self.assertRaises(FileScanError):
            scanner.scan(**_SCAN_KWARGS)

    def test_constructs_correct_abfss_path(self):
        scanner = _make_scanner([])
        scanner.scan(**_SCAN_KWARGS)
        called_path = scanner.dbutils.fs.ls.call_args[0][0]
        self.assertIn("abfss://vendor-files@osfedevuscstorage.dfs.core.windows.net/VirtaHealth/", called_path)

    def test_scanned_file_carries_correct_metadata(self):
        entry = _make_entry("VirtaHealth_Enrollment_20250501.csv", size=5000)
        scanner = _make_scanner([entry])
        result = scanner.scan(**_SCAN_KWARGS)

        sf = result[0]
        self.assertEqual(sf.size, 5000)
        self.assertEqual(sf.file_path, entry.path)
        self.assertEqual(sf.year_month, "202505")


if __name__ == "__main__":
    unittest.main(verbosity=2)
