import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import List, Optional, Tuple

from pyspark.sql import SparkSession

from .config_loader import ENV_TO_CATALOG, _SCHEMA
from .exceptions import FileStatusWriteError
from .file_scanner import ScannedFile
from .file_validator import ValidationResult
from .logging_utils import get_logger
from .retry import with_retry

logger = get_logger(__name__)

_STATUS_TABLE = "vendor_file_status"


@dataclass
class FileStatusWriter:
    """Writes scan + validation results to the vendor_file_status Delta table.

    Uses MERGE ON id so that:
    - First scan (5th): inserts new rows.
    - Re-scan (20th): updates existing rows — e.g. Failure → Success when a
      late file finally arrives.
    - Re-run of same scan: no-op for rows that haven't changed.

    All user-controlled values (vendor, file_name) are passed via
    createDataFrame — never embedded as SQL string literals.

    Usage::

        writer = FileStatusWriter(env="dev", spark=spark)
        writer.write(results, run_id="run_abc123")
    """

    env: str
    spark: SparkSession

    def __post_init__(self) -> None:
        catalog = ENV_TO_CATALOG[self.env]
        self._table = f"{catalog}.{_SCHEMA}.{_STATUS_TABLE}"

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(FileStatusWriteError,))
    def write(
        self,
        results: List[Tuple[ScannedFile, ValidationResult]],
        run_id: Optional[str] = None,
    ) -> None:
        """MERGE scan results into vendor_file_status.

        Args:
            results:  Pairs of (ScannedFile, ValidationResult) — one per file found.
            run_id:   Optional notebook/ADF run ID for traceability.

        Raises:
            FileStatusWriteError: Delta MERGE failed after retries.
        """
        if not results:
            logger.info("No scan results to write — skipping")
            return

        now = datetime.now(tz=timezone.utc).isoformat()
        rows = [
            {
                "id": _make_id(self.env, sf.vendor, sf.file_name),
                "vendor": sf.vendor,
                "file_name": sf.file_name,
                "year_month": sf.year_month,
                "status": vr.status,
                "run_id": run_id,
                "created_at": now,
            }
            for sf, vr in results
        ]

        logger.info(
            "Writing file status rows",
            extra={"context": {"table": self._table, "row_count": len(rows)}},
        )

        try:
            df = self.spark.createDataFrame(rows)
            df.createOrReplaceTempView("_vendor_file_status_new")
            self.spark.sql(
                f"""
                MERGE INTO {self._table} AS t
                USING _vendor_file_status_new AS s
                ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET
                    t.status   = s.status,
                    t.run_id   = s.run_id
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        except Exception as exc:
            raise FileStatusWriteError(
                f"Failed to write file status to '{self._table}': {exc}"
            ) from exc

        logger.info(
            "File status written successfully",
            extra={"context": {"table": self._table, "row_count": len(rows)}},
        )


# ---------------------------------------------------------------------------
# Module-level helpers
# ---------------------------------------------------------------------------

def _make_id(env: str, vendor: str, file_name: str) -> str:
    """Deterministic SHA-256 id — re-scanning the same file always resolves to the same key."""
    key = f"{env}:{vendor}:{file_name}"
    return hashlib.sha256(key.encode()).hexdigest()
