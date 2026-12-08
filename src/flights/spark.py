"""SparkSession factory and small helpers that differ between platforms."""

import os
from collections.abc import Iterator
from contextlib import contextmanager

from pyspark.sql import DataFrame, SparkSession

# UTC session time zone: a neutral zone with no daylight saving time. Flight times are wall-clock
# values with no time zone (TIMESTAMP_NTZ, see silver.to_timestamp); they are parsed in this zone and
# then cast to NTZ, which is exact in UTC (in America/Sao_Paulo a time inside a DST gap, such as
# 2018-11-04 00:30, would be moved by one hour). It is set explicitly because the default is the
# machine's zone. (spark.sql.timestampType would make every timestamp NTZ, but Databricks serverless
# does not allow changing it, so the code casts explicitly instead.)
SESSION_SETTINGS = {
    "spark.sql.session.timeZone": "UTC",
}


def on_databricks() -> bool:
    """Databricks sets this variable on every compute type, serverless included."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def create_spark(app_name: str = "brazil-flights", local: bool = True) -> SparkSession:
    """Create (or reuse) a SparkSession with Delta Lake enabled.

    local=True  -> runs on your machine using every core (local[*]). The Delta jars are fetched
                   from Maven by configure_spark_with_delta_pip (cached after the first run; the
                   Docker image downloads them at build time).
    local=False -> lets the environment decide (e.g. Dataproc on GCP configures the cluster).
                   Dataproc has no internet access, so the Delta jars are passed with --jars
                   (see gcp/03_run_pipeline.sh) instead of being downloaded here.
    On Databricks (detected, whatever `local` says) the session already exists and Delta is built in:
    only the session settings are applied.
    """
    if on_databricks():
        spark = SparkSession.builder.getOrCreate()
        for key, value in SESSION_SETTINGS.items():
            spark.conf.set(key, value)
        check_settings(spark)
        return spark

    builder = (
        SparkSession.builder.appName(app_name)
        # Delta Lake: SQL extensions (MERGE, DESCRIBE HISTORY...) and the catalog for Delta tables
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # No session-wide dynamic partition overwrite: Delta tables replace months explicitly
        # (replaceWhere, see tables.py), and Gold tables are small and rewritten in full.
    )
    for key, value in SESSION_SETTINGS.items():
        builder = builder.config(key, value)
    if local:
        from delta import configure_spark_with_delta_pip  # local only: not needed on Databricks

        builder = configure_spark_with_delta_pip(
            builder.master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")  # the default (200) is overkill on a laptop
            .config("spark.ui.showConsoleProgress", "false")
        )
    return builder.getOrCreate()


def check_settings(spark: SparkSession) -> None:
    """Fail fast if a platform ignored a setting: wrong timestamps would be silent otherwise."""
    for key, expected in SESSION_SETTINGS.items():
        actual = spark.conf.get(key)
        if actual != expected:
            raise RuntimeError(f"Spark setting {key} is {actual!r}, expected {expected!r}")


@contextmanager
def cached(df: DataFrame) -> Iterator[DataFrame]:
    """Cache a DataFrame for the duration of a block, where the platform allows it.

    Databricks serverless has no cache API (it manages caching itself) and raises an error, so
    there the block simply runs without caching: slower, same result."""
    try:
        df = df.cache()
        is_cached = True
    except Exception as error:  # noqa: BLE001 - any refusal means "no cache here"
        print(f"[spark] cache not available, continuing without it ({type(error).__name__})")
        is_cached = False
    try:
        yield df
    finally:
        if is_cached:
            df.unpersist()
