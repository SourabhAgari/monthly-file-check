from dataclasses import dataclass
from datetime import datetime
from typing import List

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower as spark_lower

from .config_loader import DeltaConfigLoader, ENV_TO_CATALOG, _SCHEMA
from .email_service import EmailService
from .exceptions import DeltaTableReadError
from .logging_utils import get_logger
from .models import CheckerInput, CheckResult
from .retry import with_retry

logger = get_logger(__name__)

_VENDOR_FILE_STATUS_TABLE = "vendor_file_status"

# Expected Delta schema for vendor_file_status:
#   id          STRING    NOT NULL
#   vendor      STRING    NOT NULL
#   file_name   STRING    NOT NULL
#   year_month  STRING    NOT NULL   -- YYYYMM
#   status      STRING    NOT NULL   -- "Success" | "Failure"
#   run_id      STRING
#   created_at  TIMESTAMP


@dataclass
class VendorFileStatusChecker:
    """Checks whether all expected vendor files arrived for a given month.

    All external dependencies (Spark, config loader, email service) are
    injected so this class is fully unit-testable without a live cluster.

    Usage::

        checker = VendorFileStatusChecker(
            inputs=CheckerInput(...),
            spark=spark,
            config_loader=DeltaConfigLoader(env, spark),
            email_service=EmailService(env, spark, dbutils),
        )
        result = checker.run()
    """

    inputs: CheckerInput
    spark: SparkSession
    config_loader: DeltaConfigLoader
    email_service: EmailService

    def __post_init__(self) -> None:
        catalog = ENV_TO_CATALOG[self.inputs.env]
        self._status_table = f"{catalog}.{_SCHEMA}.{_VENDOR_FILE_STATUS_TABLE}"

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run(self) -> CheckResult:
        """Execute the full check and, if files are missing, send an alert.

        Returns:
            CheckResult with expected / present / missing file lists.

        Raises:
            ConfigNotFoundError: Vendor not found in config table.
            DeltaTableReadError: Delta read failure after retries.
            EmailServiceError: Alert email could not be queued.
        """
        vendor = self.inputs.vendor
        year_month = self.inputs.year_month

        logger.info(
            "Monthly file check started",
            extra={"context": {"vendor": vendor, "year_month": year_month}},
        )

        expected_prefixes = self.config_loader.get_expected_file_names(vendor)
        successful_files = self._get_successful_files()

        missing = self._compute_missing_files(expected_prefixes, successful_files)
        present = [p for p in expected_prefixes if p not in missing]

        result = CheckResult(
            vendor=vendor,
            year_month=year_month,
            expected_files=expected_prefixes,
            missing_files=missing,
            present_files=present,
        )

        logger.info(
            "Monthly file check completed",
            extra={
                "context": {
                    "vendor": vendor,
                    "year_month": year_month,
                    "expected": len(expected_prefixes),
                    "present": len(present),
                    "missing": len(missing),
                    "all_present": result.all_present,
                }
            },
        )

        if result.all_present:
            logger.info(
                "All files present — no action needed",
                extra={"context": {"vendor": vendor, "year_month": year_month}},
            )
        else:
            logger.warning(
                "Missing files detected",
                extra={"context": {"vendor": vendor, "missing_files": missing}},
            )
            self._send_alert(result)

        return result

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def _get_successful_files(self) -> List[str]:
        """Read vendor_file_status and return file names with status=Success."""
        logger.info(
            "Querying file status table",
            extra={
                "context": {
                    "table": self._status_table,
                    "vendor": self.inputs.vendor,
                    "year_month": self.inputs.year_month,
                }
            },
        )
        try:
            rows = (
                self.spark.table(self._status_table)
                .filter(
                    (col("vendor") == self.inputs.vendor)
                    & (col("year_month") == self.inputs.year_month)
                    & (spark_lower(col("status")) == "success")
                )
                .select("file_name")
                .collect()
            )
        except Exception as exc:
            raise DeltaTableReadError(
                f"Failed to read '{self._status_table}' "
                f"for vendor='{self.inputs.vendor}': {exc}"
            ) from exc

        return [row["file_name"] for row in rows]

    @staticmethod
    def _compute_missing_files(
        expected_prefixes: List[str],
        successful_files: List[str],
    ) -> List[str]:
        """Return prefixes with no matching successful file.

        Matching rule: a prefix P is considered *present* when at least one
        successful file name starts with P.  Prefixes must be distinct and
        non-overlapping; overlapping prefixes are a configuration problem
        that should be fixed in the Delta config table.
        """
        return [
            prefix
            for prefix in expected_prefixes
            if not any(fname.startswith(prefix) for fname in successful_files)
        ]

    def _send_alert(self, result: CheckResult) -> None:
        vendor = result.vendor

        if "calibrate" in vendor.lower():
            # Calibrate emails use a date format expected by the client (MM-DD)
            month_date = datetime.now().strftime("%m-%d")
            subject_args: List = [month_date]
            body_args: List = [month_date]
        else:
            formatted_list = self._format_missing_file_list(result.missing_files)
            subject_args = [result.year_month]
            body_args = [result.year_month, formatted_list]

        self.email_service.send(
            vendor=vendor,
            email_type=self.inputs.email_type,
            subject_args=subject_args,
            body_args=body_args,
        )

    @staticmethod
    def _format_missing_file_list(prefixes: List[str]) -> str:
        today = datetime.now().strftime("%Y%m%d")
        return "".join(
            f"<li><strong>{prefix}_{today}</strong></li>" for prefix in prefixes
        )
