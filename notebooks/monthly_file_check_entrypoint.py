# Databricks notebook source
# DBTITLE 1,Bootstrap — add src to path
import sys

sys.path.insert(0, "/Workspace/Repos/weight-engage/monthly-file-check/src")

# COMMAND ----------

# DBTITLE 1,Imports
from typing import List

from monthly_file_check import (
    CheckerInput,
    CheckResult,
    DeltaConfigLoader,
    EmailService,
    VendorFileStatusChecker,
)
from monthly_file_check.exceptions import InputValidationError, WeightEngageError
from monthly_file_check.logging_utils import get_logger

logger = get_logger("monthly_file_check.entrypoint")

# COMMAND ----------

# DBTITLE 1,Widget definitions
# dbutils.widgets.text("yearMonth",       "")             # YYYYMM — set by ADF trigger expression
# dbutils.widgets.text("envName",         "dev")
# dbutils.widgets.text("checkType",       "first_check")  # "first_check" (5th) | "escalation" (21st)
# dbutils.widgets.text("vendor",          "")             # leave blank to run ALL vendors (default)
# dbutils.widgets.text("emailFunctionUrl","")             # Azure Function HTTP trigger URL

year_month:    str = dbutils.widgets.get("yearMonth").strip()
env:           str = dbutils.widgets.get("envName").strip()
check_type:    str = dbutils.widgets.get("checkType").strip() or "first_check"
vendor_filter: str = dbutils.widgets.get("vendor").strip()   # "" = all vendors

# COMMAND ----------

# DBTITLE 1,Validate base inputs before any I/O
try:
    # Probe with dummy vendor/email_type to validate env, year_month, check_type early.
    CheckerInput(
        vendor="__probe__",
        year_month=year_month,
        email_type="__probe__",
        check_type=check_type,
        env=env,
    )
except InputValidationError as exc:
    logger.error("Widget input validation failed", extra={"context": {"error": str(exc)}})
    raise

logger.info(
    "Base inputs validated",
    extra={
        "context": {
            "year_month": year_month,
            "env": env,
            "check_type": check_type,
            "vendor_filter": vendor_filter or "ALL",
        }
    },
)

# COMMAND ----------

# DBTITLE 1,Resolve vendor list — one cluster handles all vendors
function_url: str = dbutils.widgets.get("emailFunctionUrl").strip()

config_loader = DeltaConfigLoader(env=env, spark=spark)
email_service  = EmailService(env=env, spark=spark, function_url=function_url)

if vendor_filter:
    # Ad-hoc / targeted run: single vendor passed manually or from ADF override
    first_email_type = dbutils.widgets.get("emailType").strip()
    # For single-vendor ad-hoc, use the same template regardless of check_type
    # unless an escalation type is explicitly provided via a second widget.
    escalation_email_type = (
        dbutils.widgets.get("escalationEmailType").strip() or f"{first_email_type}_Escalation"
    )
    vendor_list = [(vendor_filter, first_email_type, escalation_email_type)]
    logger.info("Single-vendor mode", extra={"context": {"vendor": vendor_filter}})
else:
    # Scheduled run: fetch every active vendor with both email types from Delta config
    vendor_list = config_loader.get_all_vendors()
    logger.info(
        "All-vendors mode",
        extra={"context": {"vendor_count": len(vendor_list), "check_type": check_type}},
    )

# COMMAND ----------

# DBTITLE 1,Run check for each vendor — collect failures, never abort early
results: List[CheckResult] = []
failures: List[dict] = []

for vendor, first_email_type, escalation_email_type in vendor_list:

    # Select the correct email template based on which run this is
    email_type = escalation_email_type if check_type == "escalation" else first_email_type

    logger.info(
        "Processing vendor",
        extra={
            "context": {
                "vendor": vendor,
                "year_month": year_month,
                "check_type": check_type,
                "email_type": email_type,
            }
        },
    )

    try:
        inputs = CheckerInput(
            vendor=vendor,
            year_month=year_month,
            email_type=email_type,
            check_type=check_type,
            env=env,
        )
        checker = VendorFileStatusChecker(
            inputs=inputs,
            spark=spark,
            config_loader=config_loader,
            email_service=email_service,
        )
        result = checker.run()
        results.append(result)

    except WeightEngageError as exc:
        logger.error(
            "Vendor check failed",
            extra={"context": {"vendor": vendor, "check_type": check_type, "error": str(exc)}},
        )
        failures.append({"vendor": vendor, "error": str(exc)})

    except Exception as exc:
        logger.error(
            "Unexpected error for vendor",
            extra={"context": {"vendor": vendor, "error": str(exc)}},
        )
        failures.append({"vendor": vendor, "error": f"Unexpected: {exc}"})

# COMMAND ----------

# DBTITLE 1,Summary log
total   = len(vendor_list)
passed  = len(results)
failed  = len(failures)
missing = [f for r in results for f in r.missing_files]

logger.info(
    "Monthly file check complete",
    extra={
        "context": {
            "year_month": year_month,
            "env": env,
            "check_type": check_type,
            "total_vendors": total,
            "passed": passed,
            "failed": failed,
            "vendors_with_missing_files": [r.vendor for r in results if not r.all_present],
            "total_missing_files": len(missing),
        }
    },
)

# COMMAND ----------

# DBTITLE 1,Fail the job if any vendor errored — ADF marks run as Failed
if failures:
    failed_vendors = [f["vendor"] for f in failures]
    raise RuntimeError(
        f"Monthly file check ({check_type}) failed for {failed} of {total} vendor(s): "
        f"{failed_vendors}. See logs above for per-vendor details."
    )

# COMMAND ----------

# DBTITLE 1,Surface summary for downstream ADF activities
dbutils.notebook.exit(
    str(
        {
            "year_month": year_month,
            "env": env,
            "check_type": check_type,
            "total_vendors": total,
            "vendors_with_missing_files": [r.vendor for r in results if not r.all_present],
            "total_missing_files": len(missing),
        }
    )
)
