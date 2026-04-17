import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import unittest
from monthly_file_check.exceptions import InputValidationError
from monthly_file_check.models import CheckerInput, CheckResult


class TestCheckerInput(unittest.TestCase):

    def _valid_kwargs(self):
        return dict(
            vendor="VirtaHealth",
            year_month="202504",
            email_type="Missing_Files",
            env="dev",
        )

    # -- happy path ----------------------------------------------------------

    def test_valid_input_creates_instance(self):
        inp = CheckerInput(**self._valid_kwargs())
        self.assertEqual(inp.vendor, "VirtaHealth")
        self.assertEqual(inp.year_month, "202504")

    def test_all_valid_envs_accepted(self):
        for env in ("dev", "tst", "stg", "prd"):
            inp = CheckerInput(**{**self._valid_kwargs(), "env": env})
            self.assertEqual(inp.env, env)

    def test_vendor_with_spaces_and_hyphens_accepted(self):
        inp = CheckerInput(**{**self._valid_kwargs(), "vendor": "Virta-Health 2"})
        self.assertEqual(inp.vendor, "Virta-Health 2")

    def test_default_check_type_is_first_check(self):
        inp = CheckerInput(**self._valid_kwargs())
        self.assertEqual(inp.check_type, "first_check")

    def test_escalation_check_type_accepted(self):
        inp = CheckerInput(**{**self._valid_kwargs(), "check_type": "escalation"})
        self.assertEqual(inp.check_type, "escalation")

    def test_frozen_dataclass_is_immutable(self):
        inp = CheckerInput(**self._valid_kwargs())
        with self.assertRaises(Exception):
            inp.vendor = "other"  # type: ignore[misc]

    # -- validation failures -------------------------------------------------

    def test_invalid_env_raises(self):
        with self.assertRaises(InputValidationError) as ctx:
            CheckerInput(**{**self._valid_kwargs(), "env": "prod"})
        self.assertIn("env=", str(ctx.exception))

    def test_year_month_wrong_length_raises(self):
        with self.assertRaises(InputValidationError):
            CheckerInput(**{**self._valid_kwargs(), "year_month": "20254"})

    def test_year_month_non_numeric_raises(self):
        with self.assertRaises(InputValidationError):
            CheckerInput(**{**self._valid_kwargs(), "year_month": "YYYYMM"})

    def test_empty_vendor_raises(self):
        with self.assertRaises(InputValidationError):
            CheckerInput(**{**self._valid_kwargs(), "vendor": ""})

    def test_vendor_with_special_chars_raises(self):
        with self.assertRaises(InputValidationError):
            CheckerInput(**{**self._valid_kwargs(), "vendor": "Virta<script>"})

    def test_empty_email_type_raises(self):
        with self.assertRaises(InputValidationError):
            CheckerInput(**{**self._valid_kwargs(), "email_type": ""})

    def test_blank_email_type_raises(self):
        with self.assertRaises(InputValidationError):
            CheckerInput(**{**self._valid_kwargs(), "email_type": "   "})

    def test_invalid_check_type_raises(self):
        with self.assertRaises(InputValidationError) as ctx:
            CheckerInput(**{**self._valid_kwargs(), "check_type": "second_check"})
        self.assertIn("check_type=", str(ctx.exception))

    def test_multiple_errors_reported_together(self):
        with self.assertRaises(InputValidationError) as ctx:
            CheckerInput(vendor="", year_month="bad", email_type="", env="xyz")
        msg = str(ctx.exception)
        # All four errors should appear in a single exception
        self.assertIn("env=", msg)
        self.assertIn("year_month=", msg)
        self.assertIn("vendor=", msg)
        self.assertIn("email_type", msg)


class TestCheckResult(unittest.TestCase):

    def _make(self, missing):
        return CheckResult(
            vendor="VirtaHealth",
            year_month="202504",
            expected_files=["FileA", "FileB"],
            missing_files=missing,
            present_files=[f for f in ["FileA", "FileB"] if f not in missing],
        )

    def test_all_present_true_when_no_missing(self):
        self.assertTrue(self._make([]).all_present)

    def test_all_present_false_when_some_missing(self):
        self.assertFalse(self._make(["FileB"]).all_present)

    def test_checked_at_is_set_automatically(self):
        result = self._make([])
        self.assertIsNotNone(result.checked_at)


if __name__ == "__main__":
    unittest.main(verbosity=2)
