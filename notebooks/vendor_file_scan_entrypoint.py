# Databricks notebook source
# DBTITLE 1,Bootstrap — add src to path
import sys

sys.path.insert(0, "/Workspace/Repos/weight-engage/monthly-file-check/src")

# COMMAND ----------

# DBTITLE 1,Imports
from typing import List, Tuple

from monthly_file_check import (
    CheckerInput,
    DeltaConfigLoader,
    FileStatusWriter,
    FileValidator,
    VendorFileScanner,
)
from monthly_file_check.exceptions import InputValidationError, WeightEngageError
from monthly_file_check.file_scanner import ScannedFile
from monthly_file_check.file_validator import ValidationResult
from monthly_file_check.logging_utils import get_logger

logger = get_logger("monthly_file_check.scan_entrypoint")

# COMMAND ----------

# DBTITLE 1,Widget definitions
# dbutils.widgets.text("yearMonth",  "")      # YYYYMM — set by ADF trigger expression
# dbutils.widgets.text("envName",    "dev")
# dbutils.widgets.text("vendor",     "")      # leave blank to scan ALL vendors (default)
# dbutils.widgets.text("runId",      "")      # ADF pipeline run ID for traceability

year_month:    str = dbutils.widgets.get("yearMonth").strip()
env:           str = dbutils.widgets.get("envName").strip()
vendor_filter: str = dbutils.widgets.get("vendor").strip()
run_id:        str = dbutils.widgets.get("runId").strip() or None

# COMMAND ----------

# DBTITLE 1,Validate base inputs before any I/O
try:
    CheckerInput(
        vendor="__probe__",
        year_month=year_month,
        email_type="__probe__",
        env=env,
    )
except InputValidationError as exc:
    logger.error("Widget input validation failed", extra={"context": {"error": str(exc)}})
    raise

logger.info(
    "Base inputs validated",
    extra={"context": {"year_month": year_month, "env": env, "vendor_filter": vendor_filter or "ALL"}},
)

# COMMAND ----------

# DBTITLE 1,Initialise services
config_loader = DeltaConfigLoader(env=env, spark=spark)
scanner       = VendorFileScanner(env=env, dbutils=dbutils)
validator     = FileValidator(spark=spark)
writer        = FileStatusWriter(env=env, spark=spark)

# COMMAND ----------

# DBTITLE 1,Resolve vendor list
scan_configs = config_loader.get_all_vendor_scan_configs()

if vendor_filter:
    scan_configs = [c for c in scan_configs if c.vendor == vendor_filter]
    logger.info("Single-vendor mode", extra={"context": {"vendor": vendor_filter}})
else:
    logger.info("All-vendors mode", extra={"context": {"vendor_count": len(scan_configs)}})

# COMMAND ----------

# DBTITLE 1,Scan → validate → write per vendor — collect failures, never abort early
total_success = 0
total_failure = 0
failures: List[dict] = []

for config in scan_configs:
    logger.info(
        "Processing vendor",
        extra={"context": {"vendor": config.vendor, "year_month": year_month}},
    )

    try:
        # Step 1 — find files in blob storage
        scanned: List[ScannedFile] = scanner.scan(
            vendor=config.vendor,
            year_month=year_month,
            expected_prefixes=config.file_names,
            blob_container=config.blob_container,
            blob_folder=config.blob_folder,
        )

        # Step 2 — validate each file found
        results: List[Tuple[ScannedFile, ValidationResult]] = [
            (sf, validator.validate(sf.file_name, sf.file_path, sf.size))
            for sf in scanned
        ]

        # Step 3 — persist results (MERGE — idempotent re-runs safe)
        writer.write(results, run_id=run_id)

        vendor_success = sum(1 for _, vr in results if vr.is_success)
        vendor_failure = sum(1 for _, vr in results if not vr.is_success)
        total_success += vendor_success
        total_failure += vendor_failure

        logger.info(
            "Vendor scan complete",
            extra={
                "context": {
                    "vendor": config.vendor,
                    "year_month": year_month,
                    "files_found": len(scanned),
                    "success": vendor_success,
                    "failure": vendor_failure,
                }
            },
        )

    except WeightEngageError as exc:
        logger.error(
            "Vendor scan failed",
            extra={"context": {"vendor": config.vendor, "error": str(exc)}},
        )
        failures.append({"vendor": config.vendor, "error": str(exc)})

    except Exception as exc:
        logger.error(
            "Unexpected error for vendor",
            extra={"context": {"vendor": config.vendor, "error": str(exc)}},
        )
        failures.append({"vendor": config.vendor, "error": f"Unexpected: {exc}"})

# COMMAND ----------

# DBTITLE 1,Summary log
logger.info(
    "Vendor file scan complete",
    extra={
        "context": {
            "year_month": year_month,
            "env": env,
            "total_vendors": len(scan_configs),
            "total_success_files": total_success,
            "total_failure_files": total_failure,
            "vendor_errors": len(failures),
        }
    },
)

# COMMAND ----------

# DBTITLE 1,Fail the job if any vendor errored — ADF marks run as Failed
if failures:
    failed_vendors = [f["vendor"] for f in failures]
    raise RuntimeError(
        f"Vendor file scan failed for {len(failures)} of {len(scan_configs)} vendor(s): "
        f"{failed_vendors}. See logs above for per-vendor details."
    )

# COMMAND ----------

# DBTITLE 1,Surface summary for downstream ADF activities
dbutils.notebook.exit(
    str(
        {
            "year_month": year_month,
            "env": env,
            "total_vendors": len(scan_configs),
            "total_success_files": total_success,
            "total_failure_files": total_failure,
        }
    )
)
