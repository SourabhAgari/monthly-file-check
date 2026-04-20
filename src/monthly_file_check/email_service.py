import json
from dataclasses import dataclass
from typing import Any, List

import requests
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


@dataclass
class EmailService:
    """Sends alert emails by calling an Azure Function HTTP endpoint.

    Email templates are read from a Delta table.

    Args:
        env: Runtime environment token (``dev`` / ``tst`` / ``stg`` / ``prd``).
        spark: Active SparkSession.
        function_url: Azure Function HTTP trigger URL (include function key as query param).
    """

    env: str
    spark: SparkSession
    function_url: str

    def __post_init__(self) -> None:
        catalog = ENV_TO_CATALOG[self.env]
        self._template_table = f"{catalog}.{_SCHEMA}.{_EMAIL_CONFIGS_TABLE}"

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
            self._call_function(payload)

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
    def _call_function(self, payload: dict) -> None:
        try:
            response = requests.post(
                self.function_url,
                headers={"Content-Type": "application/json"},
                data=json.dumps(payload),
                timeout=30,
            )
            response.raise_for_status()
        except Exception as exc:
            raise EmailServiceError(
                f"Failed to call email Azure Function: {exc}"
            ) from exc

        logger.info(
            "Email function called successfully",
            extra={"context": {"status_code": response.status_code}},
        )
