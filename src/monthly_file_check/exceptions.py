class WeightEngageError(Exception):
    """Base exception for all weight-engage errors."""


class ConfigNotFoundError(WeightEngageError):
    """Vendor config row missing from Delta table."""


class DeltaTableReadError(WeightEngageError):
    """Delta table read failed (network, permissions, schema mismatch)."""


class EmailServiceError(WeightEngageError):
    """Email template fetch or blob write failed."""


class InputValidationError(WeightEngageError):
    """Widget input failed validation before any I/O was attempted."""


class FileRegistryError(WeightEngageError):
    """vendor_file_registry write or read operation failed."""


class FileScanError(WeightEngageError):
    """Blob folder listing failed (permissions, network, or unexpected error after retries)."""


class FileStatusWriteError(WeightEngageError):
    """vendor_file_status MERGE failed after retries."""
