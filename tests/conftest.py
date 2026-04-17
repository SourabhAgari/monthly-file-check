"""Shared fixtures and helpers for all test modules."""

import sys
from typing import List
from unittest.mock import MagicMock, patch

# ---------------------------------------------------------------------------
# Mock pyspark at import time so tests run without a Spark installation.
# Every test that needs Spark passes a MagicMock directly — these stubs
# just prevent ModuleNotFoundError when source modules are imported.
# ---------------------------------------------------------------------------
for _mod in (
    "pyspark",
    "pyspark.sql",
    "pyspark.sql.functions",
    "pyspark.sql.types",
):
    sys.modules.setdefault(_mod, MagicMock())


# ---------------------------------------------------------------------------
# Spark mock factory
# ---------------------------------------------------------------------------

def make_spark_row(**kwargs):
    """Create a dict-like object that behaves like a Spark Row for .asDict()."""
    row = MagicMock()
    row.asDict.return_value = dict(kwargs)
    for k, v in kwargs.items():
        setattr(row, k, v)
        row.__getitem__ = lambda self, key: dict(kwargs)[key]
    return row


def make_spark_mock(rows: List[dict]) -> MagicMock:
    """Return a SparkSession mock whose .table().filter().select().collect()
    chain returns *rows* (list of dicts converted to Row-like mocks).

    Usage::

        spark = make_spark_mock([{"vendor": "VirtaHealth", "file_names": [...]}])
    """
    spark = MagicMock()
    row_mocks = []
    for row_dict in rows:
        row = MagicMock()
        row.asDict.return_value = row_dict
        for k, v in row_dict.items():
            row.__getitem__ = lambda self, key, _d=row_dict: _d[key]
            setattr(row, k, v)
        row_mocks.append(row)

    (
        spark.table.return_value
        .filter.return_value
        .select.return_value
        .collect.return_value
    ) = row_mocks

    # Also support the pattern without .select()
    spark.table.return_value.filter.return_value.collect.return_value = row_mocks

    return spark


# ---------------------------------------------------------------------------
# dbutils mock factory
# ---------------------------------------------------------------------------

def make_dbutils_mock() -> MagicMock:
    """Return a dbutils mock with fs.put / fs.mv stubs."""
    dbutils = MagicMock()
    dbutils.fs.put = MagicMock()
    dbutils.fs.mv = MagicMock()
    return dbutils
