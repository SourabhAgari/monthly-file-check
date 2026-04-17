"""
FileRegistry — Delta-backed handoff table between file validation and processing.

Flow
----
1. Validation pipeline calls ``register()`` after a file passes all checks.
   A row is written to ``vendor_file_registry`` with status=``validated``.

2. Processing pipeline calls ``get_pending()`` to discover validated files,
   then ``claim_for_processing()`` to atomically transition one entry to
   ``processing``, processes the file, and calls either ``mark_processed()``
   or ``mark_failed()``.

3. Because the registry is keyed on a deterministic hash of (env, vendor,
   file_name), calling ``register()`` more than once for the same file is a
   no-op — re-validation never creates a duplicate row.

Delta schema — ``{env_catalog}.weight_engage.vendor_file_registry``
-------------------------------------------------------------------
    file_id                   STRING     NOT NULL   SHA-256(env:vendor:file_name)
    vendor                    STRING     NOT NULL
    file_name                 STRING     NOT NULL   original filename
    file_type                 STRING     NOT NULL   prefix before date portion
    file_date                 STRING     NOT NULL   YYYYMMDD extracted from filename
    year_month                STRING     NOT NULL   YYYYMM
    blob_path                 STRING     NOT NULL   full ABFSS path to blob
    status                    STRING     NOT NULL   validated|processing|processed|failed
    env                       STRING     NOT NULL
    validated_at              TIMESTAMP  NOT NULL
    run_id                    STRING
    processing_started_at     TIMESTAMP
    processing_completed_at   TIMESTAMP
    error_message             STRING
    updated_at                TIMESTAMP  NOT NULL

Migration (run once per environment)
-------------------------------------
    CREATE TABLE IF NOT EXISTS {catalog}.weight_engage.vendor_file_registry (
        file_id                 STRING     NOT NULL,
        vendor                  STRING     NOT NULL,
        file_name               STRING     NOT NULL,
        file_type               STRING     NOT NULL,
        file_date               STRING     NOT NULL,
        year_month              STRING     NOT NULL,
        blob_path               STRING     NOT NULL,
        status                  STRING     NOT NULL,
        env                     STRING     NOT NULL,
        validated_at            TIMESTAMP  NOT NULL,
        run_id                  STRING,
        processing_started_at   TIMESTAMP,
        processing_completed_at TIMESTAMP,
        error_message           STRING,
        updated_at              TIMESTAMP  NOT NULL
    )
    USING DELTA
    PARTITIONED BY (year_month, vendor);
"""

import hashlib
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import List, Optional

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from .exceptions import FileRegistryError
from .logging_utils import get_logger
from .models import FileRegistryEntry, FileStatus
from .retry import with_retry

logger = get_logger(__name__)

# env → Unity Catalog prefix (same mapping as config_loader)
_ENV_TO_CATALOG = {
    "dev": "dev_osfe",
    "tst": "test_osfe",
    "stg": "stage_osfe",
    "prd": "prod_osfe",
}
_SCHEMA = "weight_engage"
_REGISTRY_TABLE = "vendor_file_registry"

# file_id is a 64-char lowercase hex string (SHA-256).
# Validating this before embedding in SQL prevents injection even though
# the value is internally generated.
_FILE_ID_RE = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _make_file_id(env: str, vendor: str, file_name: str) -> str:
    """Deterministic SHA-256 hash so re-registering the same file is a no-op."""
    key = f"{env}:{vendor}:{file_name}"
    return hashlib.sha256(key.encode()).hexdigest()


def _validate_file_id(file_id: str) -> None:
    if not _FILE_ID_RE.match(file_id):
        raise ValueError(
            f"file_id must be a 64-char hex string, got: '{file_id}'"
        )


def _now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _row_to_entry(row) -> FileRegistryEntry:
    """Convert a Spark Row (from collect()) to a FileRegistryEntry."""
    def _ts(v) -> Optional[str]:
        return str(v) if v is not None else None

    return FileRegistryEntry(
        file_id=row["file_id"],
        vendor=row["vendor"],
        file_name=row["file_name"],
        file_type=row["file_type"],
        file_date=row["file_date"],
        year_month=row["year_month"],
        blob_path=row["blob_path"],
        status=row["status"],
        env=row["env"],
        validated_at=_ts(row["validated_at"]) or "",
        updated_at=_ts(row["updated_at"]) or "",
        run_id=row["run_id"],
        processing_started_at=_ts(row["processing_started_at"]),
        processing_completed_at=_ts(row["processing_completed_at"]),
        error_message=row["error_message"],
    )


# ---------------------------------------------------------------------------
# FileRegistry
# ---------------------------------------------------------------------------

@dataclass
class FileRegistry:
    """Delta-backed registry of validated vendor files.

    All user-controlled values (vendor, file_name, blob_path, error_message)
    are passed to Spark via ``createDataFrame`` and a temp view — they never
    appear as literals inside a SQL string, eliminating SQL-injection risk.
    The only values embedded in SQL strings are:

    * ``self._table``  — constructed from a validated env key (dev/tst/stg/prd)
    * ``file_id``      — validated as 64-char hex before use
    * ``FileStatus.*`` — hard-coded constants owned by this module

    Usage::

        registry = FileRegistry(env="dev", spark=spark)

        # After validation succeeds:
        entry = registry.register(
            vendor="VirtaHealth",
            file_name="OptumRx_Virta_Enrollment_20250401.csv",
            file_type="OptumRx_Virta_Enrollment",
            file_date="20250401",
            year_month="202504",
            blob_path="abfss://raw@storageacct.dfs.core.windows.net/...",
            run_id=run_id,
        )

        # Processing job:
        pending = registry.get_pending(year_month="202504")
        for entry in pending:
            registry.claim_for_processing(entry.file_id)
            try:
                process(entry)
                registry.mark_processed(entry.file_id)
            except Exception as exc:
                registry.mark_failed(entry.file_id, str(exc))
    """

    env: str
    spark: SparkSession

    def __post_init__(self) -> None:
        catalog = _ENV_TO_CATALOG[self.env]
        self._table = f"{catalog}.{_SCHEMA}.{_REGISTRY_TABLE}"

    # ------------------------------------------------------------------
    # Registration (validation → registry)
    # ------------------------------------------------------------------

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def register(
        self,
        vendor: str,
        file_name: str,
        file_type: str,
        file_date: str,
        year_month: str,
        blob_path: str,
        run_id: Optional[str] = None,
    ) -> FileRegistryEntry:
        """Register a validated file.  Idempotent — re-registering is a no-op.

        Uses MERGE ON file_id so a second call for the same file leaves the
        existing row untouched (processing status is preserved).

        Args:
            vendor:     Vendor name, e.g. ``"VirtaHealth"``.
            file_name:  Original filename, e.g. ``"OptumRx_Virta_Enrollment_20250401.csv"``.
            file_type:  Prefix before the date, e.g. ``"OptumRx_Virta_Enrollment"``.
            file_date:  YYYYMMDD string parsed from the filename.
            year_month: YYYYMM string.
            blob_path:  Full ABFSS path to the file in blob storage.
            run_id:     ADF pipeline run ID for end-to-end traceability.

        Returns:
            A ``FileRegistryEntry`` representing the registered state.

        Raises:
            FileRegistryError: MERGE failed after retries.
        """
        file_id = _make_file_id(self.env, vendor, file_name)
        now = _now_iso()

        logger.info(
            "Registering validated file",
            extra={
                "context": {
                    "table": self._table,
                    "vendor": vendor,
                    "file_name": file_name,
                    "year_month": year_month,
                    "file_id": file_id,
                }
            },
        )

        row = {
            "file_id": file_id,
            "vendor": vendor,
            "file_name": file_name,
            "file_type": file_type,
            "file_date": file_date,
            "year_month": year_month,
            "blob_path": blob_path,
            "status": FileStatus.VALIDATED,
            "env": self.env,
            "validated_at": now,
            "run_id": run_id,
            "processing_started_at": None,
            "processing_completed_at": None,
            "error_message": None,
            "updated_at": now,
        }

        try:
            # Pass all user-controlled values via DataFrame (not SQL literals)
            new_df = self.spark.createDataFrame([row])
            new_df.createOrReplaceTempView("_registry_new_entry")
            self.spark.sql(
                f"""
                MERGE INTO {self._table} AS t
                USING _registry_new_entry AS s
                ON t.file_id = s.file_id
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        except Exception as exc:
            raise FileRegistryError(
                f"Failed to register '{file_name}' for vendor='{vendor}': {exc}"
            ) from exc

        return FileRegistryEntry(
            file_id=file_id,
            vendor=vendor,
            file_name=file_name,
            file_type=file_type,
            file_date=file_date,
            year_month=year_month,
            blob_path=blob_path,
            status=FileStatus.VALIDATED,
            env=self.env,
            validated_at=now,
            updated_at=now,
            run_id=run_id,
        )

    # ------------------------------------------------------------------
    # Status transitions (processing pipeline)
    # ------------------------------------------------------------------

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(FileRegistryError,))
    def claim_for_processing(self, file_id: str) -> None:
        """Transition ``validated`` → ``processing``.

        The WHERE clause checks ``status = 'validated'`` so if two workers
        race on the same file_id only the first UPDATE matches — the second
        is silently skipped.

        Raises:
            ValueError:         ``file_id`` is not a valid 64-char hex string.
            FileRegistryError:  Delta UPDATE failed after retries.
        """
        _validate_file_id(file_id)
        logger.info(
            "Claiming file for processing",
            extra={"context": {"file_id": file_id}},
        )
        try:
            self.spark.sql(
                f"""
                UPDATE {self._table}
                SET    status                = '{FileStatus.PROCESSING}',
                       processing_started_at = current_timestamp(),
                       updated_at            = current_timestamp()
                WHERE  file_id = '{file_id}'
                AND    status  = '{FileStatus.VALIDATED}'
                """
            )
        except Exception as exc:
            raise FileRegistryError(
                f"Failed to claim file_id='{file_id}' for processing: {exc}"
            ) from exc

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(FileRegistryError,))
    def mark_processed(self, file_id: str) -> None:
        """Transition ``processing`` → ``processed``.

        Raises:
            ValueError:         ``file_id`` is not valid.
            FileRegistryError:  Delta UPDATE failed after retries.
        """
        _validate_file_id(file_id)
        logger.info(
            "Marking file as processed",
            extra={"context": {"file_id": file_id}},
        )
        try:
            self.spark.sql(
                f"""
                UPDATE {self._table}
                SET    status                  = '{FileStatus.PROCESSED}',
                       processing_completed_at = current_timestamp(),
                       updated_at              = current_timestamp()
                WHERE  file_id = '{file_id}'
                """
            )
        except Exception as exc:
            raise FileRegistryError(
                f"Failed to mark file_id='{file_id}' as processed: {exc}"
            ) from exc

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(FileRegistryError,))
    def mark_failed(self, file_id: str, error: str) -> None:
        """Transition → ``failed`` and persist the error message.

        ``error`` may contain arbitrary text from caught exceptions.  It is
        passed via a temp-view DataFrame so it never appears as a literal
        inside the SQL string.

        Raises:
            ValueError:         ``file_id`` is not valid.
            FileRegistryError:  Delta MERGE failed after retries.
        """
        _validate_file_id(file_id)
        logger.warning(
            "Marking file as failed",
            extra={"context": {"file_id": file_id, "error": error}},
        )
        now = _now_iso()
        update_row = {
            "file_id": file_id,
            "error_message": error,
            "updated_at": now,
        }
        try:
            update_df = self.spark.createDataFrame([update_row])
            update_df.createOrReplaceTempView("_registry_fail")
            self.spark.sql(
                f"""
                MERGE INTO {self._table} AS t
                USING _registry_fail AS s
                ON t.file_id = s.file_id
                WHEN MATCHED THEN UPDATE SET
                    t.status        = '{FileStatus.FAILED}',
                    t.error_message = s.error_message,
                    t.updated_at    = s.updated_at
                """
            )
        except Exception as exc:
            raise FileRegistryError(
                f"Failed to mark file_id='{file_id}' as failed: {exc}"
            ) from exc

    # ------------------------------------------------------------------
    # Reads (processing pipeline + monitoring)
    # ------------------------------------------------------------------

    def get_pending(
        self,
        vendor: Optional[str] = None,
        year_month: Optional[str] = None,
    ) -> List[FileRegistryEntry]:
        """Return all ``validated`` entries ready for processing.

        Args:
            vendor:     Optional filter — only entries for this vendor.
            year_month: Optional filter — only entries for this YYYYMM period.

        Returns:
            List of ``FileRegistryEntry`` objects, empty if none found.
        """
        return self.get_by_status(
            FileStatus.VALIDATED, vendor=vendor, year_month=year_month
        )

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def get_by_status(
        self,
        status: str,
        vendor: Optional[str] = None,
        year_month: Optional[str] = None,
    ) -> List[FileRegistryEntry]:
        """Return registry entries filtered by status and optional dimensions.

        Args:
            status:     One of ``FileStatus.VALIDATED``, ``PROCESSING``,
                        ``PROCESSED``, ``FAILED``.
            vendor:     Optional vendor filter.
            year_month: Optional YYYYMM filter.

        Returns:
            List of matching ``FileRegistryEntry`` objects.

        Raises:
            FileRegistryError: Delta read failed after retries.
        """
        logger.info(
            "Querying registry",
            extra={
                "context": {
                    "table": self._table,
                    "status": status,
                    "vendor": vendor,
                    "year_month": year_month,
                }
            },
        )
        try:
            df = self.spark.table(self._table).filter(col("status") == status)
            if vendor is not None:
                df = df.filter(col("vendor") == vendor)
            if year_month is not None:
                df = df.filter(col("year_month") == year_month)
            rows = df.collect()
        except Exception as exc:
            raise FileRegistryError(
                f"Failed to query '{self._table}' for status='{status}': {exc}"
            ) from exc

        return [_row_to_entry(row) for row in rows]
