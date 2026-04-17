import re
from dataclasses import dataclass
from typing import Any, List

from .exceptions import FileScanError
from .logging_utils import get_logger
from .retry import with_retry

logger = get_logger(__name__)

# Matches first 8-digit sequence in a filename — expected to be YYYYMMDD.
_DATE_RE = re.compile(r"(\d{8})")

# Error substrings that indicate the folder simply does not exist.
_NOT_FOUND_MARKERS = ("FileNotFoundException", "PathNotFound", "BlobNotFound", "does not exist")


@dataclass(frozen=True)
class ScannedFile:
    """Immutable record of one file found during a blob folder scan."""

    vendor: str
    file_name: str    # basename only, e.g. "VirtaHealth_Enrollment_20250501.csv"
    file_path: str    # full ABFSS path
    size: int         # bytes, as reported by dbutils.fs.ls()
    year_month: str   # YYYYMM derived from the date in the filename


@dataclass
class VendorFileScanner:
    """Lists vendor files from Azure Blob Storage using dbutils.fs.ls().

    Filters results to files whose names:
      1. Start with at least one expected prefix.
      2. Contain an 8-digit date (YYYYMMDD) that belongs to *year_month*.

    If the vendor folder does not exist, returns an empty list rather than
    raising — a missing folder is treated as "no files arrived".

    All other blob errors are retried up to 3 times then raised as
    FileScanError so the scan notebook can collect per-vendor failures.

    Usage::

        scanner = VendorFileScanner(env="dev", dbutils=dbutils)
        files = scanner.scan(
            vendor="VirtaHealth",
            year_month="202505",
            expected_prefixes=["VirtaHealth_Enrollment"],
            blob_container="vendor-files",
            blob_folder="VirtaHealth/",
        )
    """

    env: str
    dbutils: Any  # Databricks dbutils — injected so this class is unit-testable

    def __post_init__(self) -> None:
        self._storage_account = f"osfe{self.env}uscstorage"

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(FileScanError,))
    def scan(
        self,
        vendor: str,
        year_month: str,
        expected_prefixes: List[str],
        blob_container: str,
        blob_folder: str,
    ) -> List[ScannedFile]:
        """Return files matching expected prefixes and year_month for this vendor.

        Args:
            vendor:             Vendor name — used only for logging and ScannedFile metadata.
            year_month:         YYYYMM — only files whose embedded date starts with this
                                value are returned.
            expected_prefixes:  List of filename prefixes from vendor_file_configs.
            blob_container:     Blob container name, e.g. ``"vendor-files"``.
            blob_folder:        Folder path within container, e.g. ``"VirtaHealth/"``.

        Returns:
            List of ScannedFile — empty if folder missing or no files match.

        Raises:
            FileScanError: Unexpected blob error after retries.
        """
        folder_path = (
            f"abfss://{blob_container}@{self._storage_account}"
            f".dfs.core.windows.net/{blob_folder}"
        )
        logger.info(
            "Scanning vendor folder",
            extra={
                "context": {
                    "vendor": vendor,
                    "folder": folder_path,
                    "year_month": year_month,
                    "expected_prefixes": expected_prefixes,
                }
            },
        )

        try:
            entries = self.dbutils.fs.ls(folder_path)
        except Exception as exc:
            if _is_not_found(str(exc)):
                logger.warning(
                    "Vendor folder not found — treating as no files",
                    extra={"context": {"vendor": vendor, "folder": folder_path}},
                )
                return []
            raise FileScanError(
                f"Failed to list '{folder_path}' for vendor='{vendor}': {exc}"
            ) from exc

        matched = [
            ScannedFile(
                vendor=vendor,
                file_name=entry.name,
                file_path=entry.path,
                size=entry.size,
                year_month=year_month,
            )
            for entry in entries
            if not entry.name.endswith("/")                          # skip sub-directories
            and _date_matches(entry.name, year_month)               # date belongs to this month
            and _prefix_matches(entry.name, expected_prefixes)      # matches an expected prefix
        ]

        logger.info(
            "Scan complete",
            extra={
                "context": {
                    "vendor": vendor,
                    "year_month": year_month,
                    "total_entries": len(entries),
                    "matched_files": len(matched),
                }
            },
        )
        return matched


# ---------------------------------------------------------------------------
# Module-level helpers (pure functions — easy to unit-test independently)
# ---------------------------------------------------------------------------

def _is_not_found(error_msg: str) -> bool:
    return any(marker in error_msg for marker in _NOT_FOUND_MARKERS)


def _date_matches(file_name: str, year_month: str) -> bool:
    """Return True if the first 8-digit sequence in file_name starts with year_month."""
    match = _DATE_RE.search(file_name)
    return bool(match and match.group(1).startswith(year_month))


def _prefix_matches(file_name: str, prefixes: List[str]) -> bool:
    return any(file_name.startswith(prefix) for prefix in prefixes)
