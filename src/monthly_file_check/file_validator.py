from dataclasses import dataclass
from typing import Optional

from pyspark.sql import SparkSession

from .logging_utils import get_logger

logger = get_logger(__name__)

_SUPPORTED_FORMATS = frozenset({"csv", "parquet", "json"})


@dataclass(frozen=True)
class ValidationResult:
    """Outcome of validating a single scanned file."""

    file_name: str
    status: str              # 'Success' | 'Failure'
    reason: Optional[str] = None

    @property
    def is_success(self) -> bool:
        return self.status == "Success"


@dataclass
class FileValidator:
    """Validates a file found in blob storage before writing its status to Delta.

    Validation checks (in order):
      1. File size > 0 bytes  — catches empty/truncated uploads.
      2. Spark can read at least one row — catches corrupt files and
         format mismatches without pulling the full dataset into memory.

    A file that fails any check produces a ``ValidationResult`` with
    ``status='Failure'`` and a human-readable *reason*.  Validation
    failures are NOT exceptions — they are expected business outcomes.
    Exceptions are only raised for unexpected infrastructure errors.

    Usage::

        validator = FileValidator(spark=spark)
        result = validator.validate(
            file_name="VirtaHealth_Enrollment_20250501.csv",
            file_path="abfss://vendor-files@...",
            size=102400,
        )
    """

    spark: SparkSession

    def validate(self, file_name: str, file_path: str, size: int) -> ValidationResult:
        """Validate a single file.

        Args:
            file_name:  Basename — used for logging and the returned result.
            file_path:  Full ABFSS path — used by Spark to read the file.
            size:       Size in bytes as reported by dbutils.fs.ls().

        Returns:
            ValidationResult with status 'Success' or 'Failure'.
        """
        if size == 0:
            return self._fail(file_name, "File is empty (size=0)")

        fmt = _infer_format(file_name)
        try:
            row_count = (
                self.spark.read
                .option("header", "true")
                .format(fmt)
                .load(file_path)
                .limit(1)
                .count()
            )
        except Exception as exc:
            return self._fail(file_name, f"Spark could not read file as {fmt}: {exc}")

        if row_count == 0:
            return self._fail(file_name, "File has no data rows")

        logger.info(
            "File validation passed",
            extra={"context": {"file_name": file_name, "format": fmt}},
        )
        return ValidationResult(file_name=file_name, status="Success")

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _fail(self, file_name: str, reason: str) -> ValidationResult:
        logger.warning(
            "File validation failed",
            extra={"context": {"file_name": file_name, "reason": reason}},
        )
        return ValidationResult(file_name=file_name, status="Failure", reason=reason)


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------

def _infer_format(file_name: str) -> str:
    """Derive Spark read format from file extension, defaulting to csv."""
    ext = file_name.rsplit(".", 1)[-1].lower() if "." in file_name else ""
    return ext if ext in _SUPPORTED_FORMATS else "csv"
