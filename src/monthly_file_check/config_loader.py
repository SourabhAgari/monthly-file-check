from dataclasses import dataclass
from typing import List, Tuple

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from .exceptions import ConfigNotFoundError, DeltaTableReadError
from .logging_utils import get_logger
from .models import VendorScanConfig
from .retry import with_retry

logger = get_logger(__name__)

# Maps the short env token used in widget params to its Unity Catalog catalog name.
ENV_TO_CATALOG: dict = {
    "dev": "dev_osfe",
    "tst": "test_osfe",
    "stg": "stage_osfe",
    "prd": "prod_osfe",
}

_SCHEMA = "weight_engage"
_VENDOR_FILE_CONFIGS_TABLE = "vendor_file_configs"

# Expected Delta schema for vendor_file_configs:
#   vendor                  STRING        NOT NULL
#   file_names              ARRAY<STRING> NOT NULL   -- e.g. ["OptumRx_Virta_Health_Enrollment", ...]
#   email_type              STRING        NOT NULL   -- 1st-check template, e.g. "Missing_Files"
#   escalation_email_type   STRING        NOT NULL   -- 21st-run template, e.g. "Missing_Files_Escalation"
#   updated_at              TIMESTAMP
#
# Migration for existing tables:
#   ALTER TABLE {env}_osfe.weight_engage.vendor_file_configs
#   ADD COLUMN escalation_email_type STRING NOT NULL DEFAULT 'Missing_Files_Escalation';


@dataclass
class DeltaConfigLoader:
    """Loads vendor file-name configuration from a Delta table.

    Replaces the former CosmosDB ``weight-engage-configs`` container.
    Uses the PySpark DataFrame API exclusively so no raw SQL strings
    containing user input are ever constructed.
    """

    env: str
    spark: SparkSession

    def __post_init__(self) -> None:
        catalog = ENV_TO_CATALOG[self.env]
        self._table = f"{catalog}.{_SCHEMA}.{_VENDOR_FILE_CONFIGS_TABLE}"

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def get_expected_file_names(self, vendor: str) -> List[str]:
        """Return the list of expected file-name prefixes for *vendor*.

        Raises:
            ConfigNotFoundError: No row exists for this vendor.
            DeltaTableReadError: Spark raised an exception during the read.
        """
        logger.info(
            "Fetching file config",
            extra={"context": {"table": self._table, "vendor": vendor}},
        )

        try:
            rows = (
                self.spark.table(self._table)
                .filter(col("vendor") == vendor)
                .select("file_names")
                .collect()
            )
        except Exception as exc:
            raise DeltaTableReadError(
                f"Failed to read '{self._table}' for vendor='{vendor}': {exc}"
            ) from exc

        if not rows:
            raise ConfigNotFoundError(
                f"No file config found for vendor='{vendor}' in '{self._table}'. "
                "Ensure the vendor row exists before running this job."
            )

        file_names: List[str] = list(rows[0]["file_names"] or [])

        if not file_names:
            raise ConfigNotFoundError(
                f"vendor='{vendor}' has an empty file_names list in '{self._table}'."
            )

        logger.info(
            "Config loaded",
            extra={"context": {"vendor": vendor, "file_count": len(file_names)}},
        )
        return file_names

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def get_all_vendors(self) -> List[Tuple[str, str, str]]:
        """Return all (vendor, email_type, escalation_email_type) triples from config.

        Used by the notebook to run all vendors in a single cluster pass.
        The caller selects which email_type to use based on the ADF checkType param:
          - first_check  → use email_type
          - escalation   → use escalation_email_type

        Raises:
            ConfigNotFoundError: The config table has no rows.
            DeltaTableReadError: Spark raised an exception during the read.
        """
        logger.info(
            "Fetching all vendors from config",
            extra={"context": {"table": self._table}},
        )

        try:
            rows = (
                self.spark.table(self._table)
                .select("vendor", "email_type", "escalation_email_type")
                .distinct()
                .collect()
            )
        except Exception as exc:
            raise DeltaTableReadError(
                f"Failed to read vendor list from '{self._table}': {exc}"
            ) from exc

        if not rows:
            raise ConfigNotFoundError(
                f"No vendor rows found in '{self._table}'. "
                "Ensure at least one vendor is configured before running this job."
            )

        vendors = [
            (row["vendor"], row["email_type"], row["escalation_email_type"])
            for row in rows
        ]
        logger.info(
            "Vendor list loaded",
            extra={"context": {"vendor_count": len(vendors)}},
        )
        return vendors

    @with_retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,))
    def get_all_vendor_scan_configs(self) -> List[VendorScanConfig]:
        """Return scan config for all vendors including blob storage details.

        Used by the scan notebook to know where each vendor's files live
        and which prefixes to expect.

        Raises:
            ConfigNotFoundError: No rows in config table.
            DeltaTableReadError: Spark raised an exception during the read.
        """
        logger.info(
            "Fetching vendor scan configs",
            extra={"context": {"table": self._table}},
        )

        try:
            rows = (
                self.spark.table(self._table)
                .select(
                    "vendor",
                    "file_names",
                    "blob_container",
                    "blob_folder",
                    "email_type",
                    "escalation_email_type",
                )
                .collect()
            )
        except Exception as exc:
            raise DeltaTableReadError(
                f"Failed to read vendor scan configs from '{self._table}': {exc}"
            ) from exc

        if not rows:
            raise ConfigNotFoundError(
                f"No vendor rows found in '{self._table}'."
            )

        configs = [
            VendorScanConfig(
                vendor=row["vendor"],
                file_names=list(row["file_names"] or []),
                blob_container=row["blob_container"],
                blob_folder=row["blob_folder"] or f"{row['vendor']}/",
                email_type=row["email_type"],
                escalation_email_type=row["escalation_email_type"],
            )
            for row in rows
        ]
        logger.info(
            "Vendor scan configs loaded",
            extra={"context": {"vendor_count": len(configs)}},
        )
        return configs
