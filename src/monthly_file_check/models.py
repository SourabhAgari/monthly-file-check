import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional

from .exceptions import InputValidationError

VALID_ENVS = frozenset({"dev", "tst", "stg", "prd"})


class FileStatus:
    """Status constants for vendor_file_registry rows."""

    VALIDATED  = "validated"   # validation passed; awaiting processing
    PROCESSING = "processing"  # processing job has claimed the file
    PROCESSED  = "processed"   # processing completed successfully
    FAILED     = "failed"      # processing failed; error_message is set


@dataclass(frozen=True)
class FileRegistryEntry:
    """Immutable snapshot of one row in vendor_file_registry.

    Delta schema (auto-created by the registry if absent):

        file_id                   STRING     NOT NULL  -- SHA-256(env:vendor:file_name)
        vendor                    STRING     NOT NULL
        file_name                 STRING     NOT NULL  -- e.g. OptumRx_Virta_Enrollment_20250401.csv
        file_type                 STRING     NOT NULL  -- prefix before date
        file_date                 STRING     NOT NULL  -- YYYYMMDD from filename
        year_month                STRING     NOT NULL  -- YYYYMM
        blob_path                 STRING     NOT NULL  -- full ABFSS path
        status                    STRING     NOT NULL  -- FileStatus constant
        env                       STRING     NOT NULL
        validated_at              TIMESTAMP  NOT NULL
        run_id                    STRING
        processing_started_at     TIMESTAMP
        processing_completed_at   TIMESTAMP
        error_message             STRING
        updated_at                TIMESTAMP  NOT NULL
    """

    file_id: str
    vendor: str
    file_name: str
    file_type: str
    file_date: str       # YYYYMMDD
    year_month: str      # YYYYMM
    blob_path: str
    status: str          # FileStatus constant
    env: str
    validated_at: str    # ISO-8601 string
    updated_at: str      # ISO-8601 string
    run_id: Optional[str] = None
    processing_started_at: Optional[str] = None
    processing_completed_at: Optional[str] = None
    error_message: Optional[str] = None
@dataclass(frozen=True)
class VendorScanConfig:
    """Immutable config for scanning one vendor's blob folder.

    Loaded from vendor_file_configs by DeltaConfigLoader.get_all_vendor_scan_configs().
    """

    vendor: str
    file_names: List[str]           # expected filename prefixes
    blob_container: str             # e.g. "vendor-files"
    blob_folder: str                # e.g. "VirtaHealth/" — defaults to "{vendor}/" if blank
    email_type: str
    escalation_email_type: str


VALID_CHECK_TYPES = frozenset({"first_check", "escalation"})
_YEAR_MONTH_RE = re.compile(r"^\d{6}$")
_VENDOR_RE = re.compile(r"^[A-Za-z0-9_\- ]+$")


@dataclass(frozen=True)
class CheckerInput:
    """Validated, immutable container for notebook widget inputs."""

    vendor: str
    year_month: str
    email_type: str
    env: str
    check_type: str = "first_check"  # "first_check" | "escalation"

    def __post_init__(self) -> None:
        errors: List[str] = []

        if self.env not in VALID_ENVS:
            errors.append(f"env='{self.env}' must be one of {sorted(VALID_ENVS)}")

        if not _YEAR_MONTH_RE.match(self.year_month):
            errors.append(
                f"year_month='{self.year_month}' must be 6 digits in YYYYMM format"
            )

        if not self.vendor or not _VENDOR_RE.match(self.vendor):
            errors.append(
                f"vendor='{self.vendor}' must be non-empty and contain only "
                "alphanumeric characters, spaces, hyphens, or underscores"
            )

        if not self.email_type or not self.email_type.strip():
            errors.append("email_type cannot be empty or blank")

        if self.check_type not in VALID_CHECK_TYPES:
            errors.append(
                f"check_type='{self.check_type}' must be one of {sorted(VALID_CHECK_TYPES)}"
            )

        if errors:
            raise InputValidationError(
                "Widget input validation failed:\n  - " + "\n  - ".join(errors)
            )


@dataclass
class CheckResult:
    """Outcome of a single monthly file check run."""

    vendor: str
    year_month: str
    expected_files: List[str]
    missing_files: List[str]
    present_files: List[str]
    checked_at: datetime = field(default_factory=datetime.utcnow)

    @property
    def all_present(self) -> bool:
        return len(self.missing_files) == 0
