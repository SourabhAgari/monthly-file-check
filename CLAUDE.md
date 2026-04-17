# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Run all tests
pytest tests/

# Run a single test file
pytest tests/test_checker.py

# Run a single test class or method
pytest tests/test_checker.py::TestComputeMissingFiles
pytest tests/test_checker.py::TestComputeMissingFiles::test_partial_missing

# Run with coverage
pytest tests/ --cov=src/monthly_file_check

# Type checking
mypy src/

# Lint
ruff check src/ tests/
ruff format src/ tests/
```

No build step — this is a pure Python package installed via `sys.path.insert` in the Databricks notebook.

## Architecture

This is a Databricks-native Python library with two responsibilities:

1. **Scan & validate** — on the 5th and 20th of each month, scan vendor blob folders, validate each file, and write results to `vendor_file_status`.
2. **Check & alert** — after scanning, check whether all expected files arrived and send alert emails for any that are missing.

Both flows run as Databricks notebooks. ADF chains scan → check on the 5th and 20th.

### Full data flow

```
Blob Storage (vendor-files container)
  /VirtaHealth/
  /Calibrate/
  /OptumRx/
       │
       │ dbutils.fs.ls() per vendor
       ▼
vendor_file_configs ──────────────────────▶ VendorFileScanner
(blob_container, blob_folder,                     │
 file_names, email_type)                          │ file paths found
                                                  ▼
                                           FileValidator
                                           (prefix match, date match,
                                            non-empty, Spark-readable)
                                                  │
                                      ┌───────────┴───────────┐
                                  Success                  Failure
                                      └───────────┬───────────┘
                                                  ▼
                                           FileStatusWriter
                                           (MERGE on SHA-256 id)
                                                  │
                                                  ▼
                                         vendor_file_status
                                                  │
                                                  ▼
                              vendor_file_configs ──▶ VendorFileStatusChecker
                                                  │
                                     ┌────────────┴────────────┐
                                all present              files missing
                                     │                         │
                                no action               email_configs
                                                              │
                                                        EmailService
                                                              │
                                                    Blob Storage
                                                 (weight-engage-email)
                                                              │
                                                   downstream email sender
```

### Schedule

| Date | What runs |
|---|---|
| 5th of month | Scan notebook → Check notebook (first_check) |
| 20th of month | Scan notebook → Check notebook (escalation) |

### Delta tables (all in `{env}_osfe.weight_engage`)

| Table | Purpose | Written by | Read by |
|---|---|---|---|
| `vendor_file_configs` | Expected file prefixes, blob paths, email template names | manual seed data | DeltaConfigLoader, VendorFileScanner |
| `vendor_file_status` | Every file scanned — Success or Failure | FileStatusWriter (new) | VendorFileStatusChecker |
| `email_configs` | Email templates per vendor + type | manual seed data | EmailService |
| `vendor_file_registry` | Validation → processing handoff lifecycle | FileRegistry | processing pipeline only |

### Delta table schemas

**`vendor_file_configs`**
```
vendor                  STRING        NOT NULL   -- vendor name
file_names              ARRAY<STRING> NOT NULL   -- expected filename prefixes
email_type              STRING        NOT NULL   -- first-check template name
escalation_email_type   STRING        NOT NULL   -- escalation template name
blob_container          STRING        NOT NULL   -- e.g. "vendor-files"
blob_folder             STRING        NOT NULL   -- e.g. "VirtaHealth/" (defaults to "{vendor}/")
updated_at              TIMESTAMP
```

**`vendor_file_status`**
```
id          STRING    NOT NULL   -- SHA-256(env:vendor:file_name), primary key for MERGE
vendor      STRING    NOT NULL
file_name   STRING    NOT NULL   -- actual filename found in blob
year_month  STRING    NOT NULL   -- YYYYMM derived from filename
status      STRING    NOT NULL   -- 'Success' | 'Failure'
run_id      STRING               -- notebook run ID for traceability
created_at  TIMESTAMP
```

**`email_configs`**
```
vendor      STRING        NOT NULL
email_type  STRING        NOT NULL
to          ARRAY<STRING> NOT NULL
cc          ARRAY<STRING>
subject     STRING        NOT NULL   -- Python format string: {0}=year_month
body        STRING        NOT NULL   -- Python format string: {0}=year_month, {1}=file list HTML
```

### New components to be built

| File | Class | Responsibility |
|---|---|---|
| `src/monthly_file_check/file_scanner.py` | `VendorFileScanner` | `dbutils.fs.ls()` per vendor folder, returns matching file paths |
| `src/monthly_file_check/file_validator.py` | `FileValidator` | validates prefix, date, size, Spark-readability per file |
| `src/monthly_file_check/file_status_writer.py` | `FileStatusWriter` | MERGE rows into `vendor_file_status` |
| `notebooks/vendor_file_scan_entrypoint.py` | — | orchestrates scan → validate → write for all vendors |
| `tests/test_file_scanner.py` | — | unit tests for VendorFileScanner |
| `tests/test_file_validator.py` | — | unit tests for FileValidator |
| `tests/test_file_status_writer.py` | — | unit tests for FileStatusWriter |

### Scan notebook flow

```
1. Read widgets: year_month, env, check_type, vendor_filter
2. DeltaConfigLoader.get_all_vendors() → vendor list + blob paths
3. For each vendor:
   a. VendorFileScanner.scan() → list of file paths from blob
   b. For each file found:
      - FileValidator.validate() → Success or Failure + reason
   c. FileStatusWriter.write() → MERGE rows into vendor_file_status
4. Collect per-vendor failures, never abort early
5. If any vendor errored → raise RuntimeError (ADF marks Failed)
6. dbutils.notebook.exit() with summary
```

### `vendor_file_status` id — how it works

`id = SHA-256("{env}:{vendor}:{file_name}")`

- Uniquely identifies one file in one environment
- Drives idempotent MERGE — re-running scan never creates duplicate rows
- On re-scan: if file was `Failure` on 5th and valid on 20th → same `id` → UPDATE to `Success`
- Separates same-named files across environments (dev vs prd never collide)

### Test cases to implement

**VendorFileScanner:**
- Folder exists, files found matching prefix
- Folder exists, no files found
- Folder exists, files found but no prefix match
- Folder exists, partial prefix match
- Folder does not exist
- Blob storage unreachable
- Multiple vendors — one fails, others continue

**FileValidator:**
- All checks pass → Success
- Filename does not match any expected prefix
- Date in filename does not belong to expected year_month
- File size is 0 bytes
- Spark cannot read the file
- Date portion in filename is malformed

**FileStatusWriter:**
- No row exists → inserts Success row
- No row exists → inserts Failure row
- Failure row exists → updates to Success (late file arrival)
- Success row exists → re-scan does not overwrite (idempotent)
- Two files same vendor same month → two separate rows
- Delta write fails after retries → raises error

**Scan notebook (end-to-end):**
- All vendors, all files present → all Success rows written
- All vendors, no files present → no rows written, exits cleanly
- One vendor missing, others succeed → partial rows written
- One vendor crashes → error collected, others continue, RuntimeError raised
- Re-run same day → MERGE produces no duplicates
- Late file: 5th writes Failure, 20th updates to Success

### Environment mapping

`env` widget value → Unity Catalog: `dev` → `dev_osfe`, `tst` → `test_osfe`, `stg` → `stage_osfe`, `prd` → `prod_osfe`

Storage account pattern: `osfe{env}uscstorage` (e.g. `osfedevuscstorage`)

### Key design decisions

- **Dependency injection throughout**: all classes accept `spark` and `dbutils` as constructor args — never import them directly. This makes every class fully unit-testable without a live cluster.
- **No Spark in tests**: `requirements-dev.txt` intentionally excludes PySpark. All tests mock the Spark/dbutils layer using `unittest.mock.MagicMock`.
- **Prefix matching**: A file is "present" if any successful `file_name` starts with the expected prefix. The checker loops over expected prefixes from config — a missing file simply has no row in `vendor_file_status`.
- **Calibrate vendor special case**: `VendorFileStatusChecker._send_alert` uses `MM-DD` date format for vendors whose name contains "calibrate" (case-insensitive), instead of the standard `YYYYMM` format.
- **Email delivery**: Emails are not sent via SMTP directly. A JSON payload is written to blob storage (`abfss://weight-engage-email@osfe{env}uscstorage.dfs.core.windows.net/`). A separate downstream process picks these up.
- **Retry decorator**: `@with_retry(max_attempts=3, backoff_base=2.0)` is applied to all Delta reads and blob writes. Exponential backoff: 0s, 2s, 4s.
- **Idempotent writes**: Both `FileRegistry.register()` and `FileStatusWriter.write()` use Delta MERGE on a SHA-256 hash key — re-running either is always safe.
- **SQL injection prevention**: User-controlled values are passed to Spark via `createDataFrame` + temp views, never as SQL string literals.

### Exception hierarchy

All domain errors extend `WeightEngageError`. Both notebooks catch `WeightEngageError` per-vendor (continue to next vendor), collect failures, then raise `RuntimeError` at the end if any vendor failed.
