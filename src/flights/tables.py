"""Delta Lake helpers shared by the layers.

Bronze, Silver and the aerodrome registry are Delta tables: every write is an ACID transaction,
recorded in the table's history (DESCRIBE HISTORY) and readable later with time travel.

A table location is either a PATH or a TABLE NAME:
  - path ("data/silver/flights", "gs://bucket/silver/flights"): local runs and Dataproc;
  - name ("workspace.brazil_flights.silver_flights"): Databricks with Unity Catalog, where tables are
    governed objects in a catalog. Unity Catalog does not accept Delta tables written to a file path
    in a volume (volumes are for files), so there the pipeline uses managed tables.

Gold: on a path it is plain Parquet, because it is small, rebuilt in full every run and exported to
BigQuery with `bq load *.parquet`. A Delta overwrite leaves the previous files in the folder (until
VACUUM), so loading `*.parquet` from a Delta folder would count old and new rows together. As a table
name (Databricks) it is a managed Delta table, queried with SQL in the workspace.

Two ways to write (like dbt's full refresh vs incremental):
  - months=None  -> full refresh: the whole table is replaced;
  - months=[...] -> only those months change (replaceWhere in Bronze, MERGE in Silver).
"""

import re

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

MONTH = re.compile(r"^\d{4}-\d{2}$")
# schema.table or catalog.schema.table; a path always has a "/" (Paths joins folders with it)
TABLE_NAME = re.compile(r"^\w+(\.\w+){1,2}$")


def is_table_name(location: str) -> bool:
    return bool(TABLE_NAME.match(location))


def read_table(spark: SparkSession, location: str) -> DataFrame:
    if is_table_name(location):
        return spark.read.table(location)
    return spark.read.format("delta").load(location)


def is_table(spark: SparkSession, location: str) -> bool:
    if is_table_name(location):
        return spark.catalog.tableExists(location)
    return DeltaTable.isDeltaTable(spark, location)


def delta_table(spark: SparkSession, location: str) -> DeltaTable:
    """The DeltaTable handle (MERGE, history) for a path or a table name."""
    if is_table_name(location):
        return DeltaTable.forName(spark, location)
    return DeltaTable.forPath(spark, location)


def months_predicate(months: list[str], column: str = "ref_month", alias: str = "") -> str:
    """['2025-01', '2025-02'] -> "ref_month IN ('2025-01', '2025-02')".
    Months are validated first, because the predicate is SQL text."""
    bad = [m for m in months if not MONTH.match(m)]
    if bad or not months:
        raise ValueError(f"Months must look like YYYY-MM, got: {bad or months}")
    prefix = f"{alias}." if alias else ""
    return f"{prefix}{column} IN ({', '.join(repr(m) for m in sorted(months))})"


def write_table(
    df: DataFrame, location: str, months: list[str] | None = None, partition_by: str | None = "ref_month"
) -> None:
    """Full refresh (months=None) or replace only the given months (replaceWhere), atomically."""
    writer = df.write.format("delta").mode("overwrite")
    if months is None:
        writer = writer.option("overwriteSchema", "true")  # a full refresh may change the schema
    else:
        # a republished month may bring a new source column: add it instead of failing
        writer = writer.option("replaceWhere", months_predicate(months)).option("mergeSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    if is_table_name(location):
        writer.saveAsTable(location)
    else:
        writer.save(location)


def write_gold(df: DataFrame, location: str) -> None:
    """Gold tables are small: a single file is easier to load into BigQuery or open with pandas.
    Parquet on a path (see the module docstring), a managed Delta table on a table name."""
    df = df.coalesce(1)
    if is_table_name(location):
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(location)
    else:
        df.write.mode("overwrite").parquet(location)


def read_gold(spark: SparkSession, location: str) -> DataFrame:
    return spark.read.table(location) if is_table_name(location) else spark.read.parquet(location)


def last_operation(spark: SparkSession, location: str) -> dict:
    """Version, operation and metrics of the latest commit (e.g. MERGE counts)."""
    row = delta_table(spark, location).history(1).first()
    return {"version": row.version, "operation": row.operation, "metrics": dict(row.operationMetrics or {})}
