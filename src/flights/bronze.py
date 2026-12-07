"""Bronze layer: read the ANAC CSV files and store them as Parquet without changing values.

Things to watch out for in the ANAC files:
  - the 1st line is "Atualizado em: ..." (last updated); the real header is on the 2nd line;
  - the separator is a semicolon;
  - files are UTF-8 with a BOM;
  - the reference month must come from the FILE NAME (VRA_2026_09.csv), not from the
    flight date, because flights around midnight at month end show up in the previous file.
"""

import re
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.columns import normalize_columns
from flights.tables import is_table, months_predicate, read_table, write_table

FILE_PATTERN = re.compile(r"VRA_(\d{4})_?(\d{1,2})\.csv$", re.IGNORECASE)


def ref_month_from_file(path: str) -> str:
    """'.../VRA_2026_9.csv' or '.../VRA_2026_09.csv' -> '2026-09'."""
    match = FILE_PATTERN.search(path)
    if not match:
        raise ValueError(f"File name does not match VRA_YYYY_MM.csv: {path}")
    year, month = match.groups()
    return f"{year}-{int(month):02d}"


def list_csv_files(spark: SparkSession, folder: str) -> list[str]:
    """List the .csv files in a folder. Works on local disk and on Google Cloud Storage
    because it uses Spark's own file system layer (Hadoop FileSystem)."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(folder)
    fs = path.getFileSystem(conf)
    if not fs.exists(path):
        return []
    return sorted(
        status.getPath().toString()
        for status in fs.listStatus(path)
        if status.getPath().getName().lower().endswith(".csv")
    )


def read_vra_file(spark: SparkSession, path: str) -> DataFrame:
    """Read one monthly VRA CSV, skipping the 'Atualizado em' line and handling the BOM."""
    lines = (
        spark.read.text(path)
        .select(F.regexp_replace("value", "^﻿", "").alias("value"))
        .filter(~F.lower(F.col("value")).startswith("atualizado"))
        .filter(F.length(F.trim("value")) > 0)
    )
    df = spark.read.csv(
        lines.rdd.map(lambda row: row.value),
        sep=";",
        header=True,
        inferSchema=False,  # everything stays a string in Bronze; typing is Silver's job
    )
    return (
        normalize_columns(df)
        .withColumn("ref_month", F.lit(ref_month_from_file(path)))
        .withColumn("source_file", F.lit(path.split("/")[-1]))
        .withColumn("ingested_at", F.current_timestamp())
    )


def run_bronze(spark: SparkSession, source: str, target: str, months: list[str] | None = None) -> int:
    """Load the monthly CSVs into the Bronze Delta table.

    months=None   -> every file, full refresh of the table.
    months=[...]  -> only those months' files; the other months of the table stay untouched
                     (replaceWhere: the swap is atomic, a failed run leaves the old data in place)."""
    files = list_csv_files(spark, source)
    if not files:
        raise FileNotFoundError(f"No CSV files found in {source}. Run first: python scripts/download_data.py")
    if months is not None:
        files = [f for f in files if ref_month_from_file(f) in months]
        if not files:
            raise FileNotFoundError(f"No CSV files for months {months} in {source}")
    print(f"[bronze] {len(files)} file(s) found")

    dfs = [read_vra_file(spark, f) for f in files]
    # unionByName matches columns by name; allowMissingColumns covers months with different columns
    bronze = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

    incremental = months is not None and is_table(spark, target)
    write_table(bronze, target, months if incremental else None)
    written = read_table(spark, target)
    if months is not None:
        written = written.filter(months_predicate(months))
    total = written.count()
    print(f"[bronze] {total:,} rows written to {target}" + (f" (months {', '.join(months)})" if months else ""))
    return total
