import json
import uuid
from dataclasses import dataclass
from typing import Any, List, Protocol, runtime_checkable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from .config_loader import ENV_TO_CATALOG, _SCHEMA
from .exceptions import EmailServiceError
from .logging_utils import get_logger
from .retry import with_retry

logger = get_logger(__name__)

_EMAIL_CONFIGS_TABLE = "email_configs"

# Expected Delta schema for email_configs:
#   vendor      STRING        NOT NULL
#   email_type  STRING        NOT NULL
#   to          ARRAY<STRING> NOT NULL
#   cc          ARRAY<STRING>
#   subject     STRING        NOT NULL   -- Python format string, e.g. "Files missing for {0}"
#   body        STRING        NOT NULL   -- Python format string


@runtime_checkable
class _DbutilsProtocol(Protocol):
    """Minimal interface of Databricks dbutils used by EmailService.

    Defined as a Protocol so it can be replaced with a mock in tests
    without importing the real dbutils.
    """

    class fs:  # noqa: N801
        @staticmethod
        def put(path: str, content: str, overwrite: bool = False) -> None: ...

        @staticmethod
        def mv(source: str, destination: str) -> None: ...


@dataclass
class EmailService:
    """Sends alert emails by writing JSON payloads to Azure Blob Storage.

    Email templates are read from a Delta table, replacing the former
    CosmosDB ``weight-engage-configs`` container.

    Args:
        env: Runtime environment token (``dev`` / ``tst`` / ``stg`` / ``prd``).
        spark: Active SparkSession.
        dbutils: Databricks dbutils injected by the notebook entry point.
            Injected (not imported directly) so this class remains unit-testable.
    """

    env: str
    spark: SparkSession
    dbutils: Any  # _DbutilsProtocol at runtime; Any to avoid hard import

    def __post_init__(self) -> None:
        catalog = ENV_TO_CATALOG[self.env]
        self._template_table = f"{catalog}.{_SCHEMA}.{_EMAIL_CONFIGS_TABLE}"
        self._storage_account = f"osfe{self.env}uscstorage"
        self._blob_container = "weight-engage-email"

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def send(
        self,
        vendor: str,
        email_type: str,
        subject_args: List[Any],
        body_args: List[Any],
    ) -> None:
        """Fetch templates, format them, and queue each one to blob storage."""
        raw_templates = self._fetch_templates(vendor, email_type)

        if not raw_templates:
            raise EmailServiceError(
                f"No email templates found for vendor='{vendor}' "
                f"email_type='{email_type}' in '{self._template_table}'"
            )

        for template in raw_templates:
            subject = self._safe_format(template["subject"], subject_args, "subject")
            body = self._safe_format(template["body"], body_args, "body")
            payload = {
                "to": list(template["to"]),
                "cc": list(template.get("cc") or []),
                "subject": subject,
                "body": body,
            }
            self._write_to_blob(payload, vendor, email_type)

        logger.info(
            "Emails queued",
            extra={
                "context": {
                    "vendor": vendor,
                    "email_type": email_type,
                    "count": len(raw_templates),
                }
            },
        )

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def _fetch_templates(self, vendor: str, email_type: str) -> List[dict]:
        try:
            rows = (
                self.spark.table(self._template_table)
                .filter(
                    (col("vendor") == vendor) & (col("email_type") == email_type)
                )
                .collect()
            )
            return [row.asDict() for row in rows]
        except Exception as exc:
            raise EmailServiceError(
                f"Failed to read email templates from '{self._template_table}': {exc}"
            ) from exc

    @staticmethod
    def _safe_format(template_str: str, args: List[Any], field_name: str) -> str:
        try:
            return template_str.format(*args)
        except (IndexError, KeyError) as exc:
            raise EmailServiceError(
                f"Failed to format email {field_name}: "
                f"template='{template_str}', args={args}: {exc}"
            ) from exc

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def _write_to_blob(
        self, payload: dict, vendor: str, email_type: str
    ) -> None:
        filename = f"{vendor}_{email_type}_{uuid.uuid4().hex}.json"
        tmp_path = f"dbfs:/tmp/{filename}"
        destination = (
            f"abfss://{self._blob_container}@{self._storage_account}"
            f".dfs.core.windows.net/{filename}"
        )
        try:
            self.dbutils.fs.put(tmp_path, json.dumps(payload, indent=2), overwrite=True)
            self.dbutils.fs.mv(tmp_path, destination)
        except Exception as exc:
            raise EmailServiceError(
                f"Failed to write email payload to blob storage '{destination}': {exc}"
            ) from exc

        logger.info(
            "Email payload written",
            extra={"context": {"destination": destination}},
        )
