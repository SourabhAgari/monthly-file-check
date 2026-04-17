import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import json
import unittest
from unittest.mock import MagicMock, call, patch

from monthly_file_check.email_service import EmailService
from monthly_file_check.exceptions import EmailServiceError


def _make_spark_with_templates(templates):
    """templates: list of dicts with keys vendor, email_type, to, cc, subject, body."""
    spark = MagicMock()
    row_mocks = []
    for t in templates:
        r = MagicMock()
        r.asDict.return_value = t
        row_mocks.append(r)

    (
        spark.table.return_value
        .filter.return_value
        .collect.return_value
    ) = row_mocks
    return spark


def _make_dbutils():
    d = MagicMock()
    d.fs.put = MagicMock()
    d.fs.mv = MagicMock()
    return d


_TEMPLATE = {
    "vendor": "VirtaHealth",
    "email_type": "Missing_Files",
    "to": ["team@example.com"],
    "cc": [],
    "subject": "Missing files for {0}",
    "body": "<p>Missing for {0}: {1}</p>",
}


class TestEmailService(unittest.TestCase):

    def _service(self, spark, dbutils=None):
        return EmailService(
            env="dev",
            spark=spark,
            dbutils=dbutils or _make_dbutils(),
        )

    # -- happy path ----------------------------------------------------------

    def test_send_writes_payload_to_blob(self):
        spark = _make_spark_with_templates([_TEMPLATE])
        dbutils = _make_dbutils()
        svc = self._service(spark, dbutils)

        svc.send(
            vendor="VirtaHealth",
            email_type="Missing_Files",
            subject_args=["202504"],
            body_args=["202504", "<li>FileA</li>"],
        )

        dbutils.fs.put.assert_called_once()
        dbutils.fs.mv.assert_called_once()

    def test_send_formats_subject_and_body(self):
        spark = _make_spark_with_templates([_TEMPLATE])
        dbutils = _make_dbutils()
        svc = self._service(spark, dbutils)

        svc.send(
            vendor="VirtaHealth",
            email_type="Missing_Files",
            subject_args=["202504"],
            body_args=["202504", "<li>FileA</li>"],
        )

        # Inspect what was written to dbfs
        put_args = dbutils.fs.put.call_args
        payload = json.loads(put_args[0][1])
        self.assertEqual(payload["subject"], "Missing files for 202504")
        self.assertIn("202504", payload["body"])
        self.assertIn("<li>FileA</li>", payload["body"])

    def test_send_multiple_templates_writes_multiple_blobs(self):
        template2 = {**_TEMPLATE, "to": ["other@example.com"]}
        spark = _make_spark_with_templates([_TEMPLATE, template2])
        dbutils = _make_dbutils()
        svc = self._service(spark, dbutils)

        svc.send(
            vendor="VirtaHealth",
            email_type="Missing_Files",
            subject_args=["202504"],
            body_args=["202504", ""],
        )

        self.assertEqual(dbutils.fs.put.call_count, 2)
        self.assertEqual(dbutils.fs.mv.call_count, 2)

    def test_uses_correct_table(self):
        spark = _make_spark_with_templates([_TEMPLATE])
        svc = self._service(spark)
        svc.send("VirtaHealth", "Missing_Files", ["202504"], ["202504", ""])

        spark.table.assert_called_once_with(
            "dev_osfe.weight_engage.email_configs"
        )

    def test_destination_path_uses_env_storage_account(self):
        spark = _make_spark_with_templates([_TEMPLATE])
        dbutils = _make_dbutils()
        svc = self._service(spark, dbutils)
        svc.send("VirtaHealth", "Missing_Files", ["202504"], ["202504", ""])

        mv_args = dbutils.fs.mv.call_args[0]
        destination = mv_args[1]
        self.assertIn("osfedevuscstorage", destination)
        self.assertIn("weight-engage-email", destination)

    # -- error paths ---------------------------------------------------------

    def test_raises_when_no_templates_found(self):
        spark = _make_spark_with_templates([])
        svc = self._service(spark)

        with self.assertRaises(EmailServiceError) as ctx:
            svc.send("UnknownVendor", "Missing_Files", [], [])
        self.assertIn("No email templates found", str(ctx.exception))

    def test_raises_email_service_error_on_bad_subject_format(self):
        bad_template = {**_TEMPLATE, "subject": "Missing for {0} and {1}"}
        spark = _make_spark_with_templates([bad_template])
        svc = self._service(spark)

        with self.assertRaises(EmailServiceError) as ctx:
            # Only 1 arg but template expects 2
            svc.send("VirtaHealth", "Missing_Files", ["202504"], ["202504", ""])
        self.assertIn("subject", str(ctx.exception))

    def test_raises_email_service_error_on_spark_failure(self):
        spark = MagicMock()
        spark.table.side_effect = RuntimeError("Spark down")
        svc = self._service(spark)

        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(EmailServiceError):
                svc.send("VirtaHealth", "Missing_Files", ["202504"], ["202504", ""])

    def test_raises_email_service_error_on_blob_write_failure(self):
        spark = _make_spark_with_templates([_TEMPLATE])
        dbutils = _make_dbutils()
        dbutils.fs.put.side_effect = RuntimeError("storage unavailable")
        svc = self._service(spark, dbutils)

        with patch("monthly_file_check.retry.time.sleep"):
            with self.assertRaises(EmailServiceError) as ctx:
                svc.send("VirtaHealth", "Missing_Files", ["202504"], ["202504", ""])
        self.assertIn("blob storage", str(ctx.exception))

    def test_retries_blob_write_on_transient_failure(self):
        spark = _make_spark_with_templates([_TEMPLATE])
        dbutils = _make_dbutils()
        # Fail once, succeed on second attempt
        dbutils.fs.put.side_effect = [RuntimeError("transient"), None]
        svc = self._service(spark, dbutils)

        with patch("monthly_file_check.retry.time.sleep"):
            svc.send("VirtaHealth", "Missing_Files", ["202504"], ["202504", ""])

        self.assertEqual(dbutils.fs.put.call_count, 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
