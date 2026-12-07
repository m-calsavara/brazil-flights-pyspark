"""Delta Lake helpers shared by the layers.

Bronze, Silver and the aerodrome registry are Delta tables: every write is an ACID transaction,
recorded in the table's history (DESCRIBE HISTORY) and readable later with time travel.
Gold stays plain Parquet: it is small, rebuilt in full every run and exported to BigQuery with
`bq load *.parquet`. A Delta overwrite leaves the previous files in the folder (until VACUUM),
so loading `*.parquet` from a Delta folder would count old and new rows together.

Two ways to write (like dbt's full refresh vs incremental):
  - months=None  -> full refresh: the whole table is replaced;
  - months=[...] -> only those months change (replaceWhere in Bronze, MERGE in Silver).
"""

import re

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

MONTH = re.compile(r"^\d{4}-\d{2}$")


def read_table(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def is_table(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def months_predicate(months: list[str], column: str = "ref_month", alias: str = "") -> str:
    """['2025-01', '2025-02'] -> "ref_month IN ('2025-01', '2025-02')".
    Months are validated first, because the predicate is SQL text."""
    bad = [m for m in months if not MONTH.match(m)]
    if bad or not months:
        raise ValueError(f"Months must look like YYYY-MM, got: {bad or months}")
    prefix = f"{alias}." if alias else ""
    return f"{prefix}{column} IN ({', '.join(repr(m) for m in sorted(months))})"


def write_table(df: DataFrame, path: str, months: list[str] | None = None, partition_by: str | None = "ref_month"):
    """Full refresh (months=None) or replace only the given months (replaceWhere), atomically."""
    writer = df.write.format("delta").mode("overwrite")
    if months is None:
        writer = writer.option("overwriteSchema", "true")  # a full refresh may change the schema
    else:
        # a republished month may bring a new source column: add it instead of failing
        writer = writer.option("replaceWhere", months_predicate(months)).option("mergeSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.save(path)


def last_operation(spark: SparkSession, path: str) -> dict:
    """Version, operation and metrics of the latest commit (e.g. MERGE counts)."""
    row = DeltaTable.forPath(spark, path).history(1).first()
    return {"version": row.version, "operation": row.operation, "metrics": dict(row.operationMetrics or {})}
