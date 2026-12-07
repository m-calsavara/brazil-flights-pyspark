"""SparkSession factory."""

from pyspark.sql import SparkSession


def create_spark(app_name: str = "brazil-flights", local: bool = True) -> SparkSession:
    """Create (or reuse) a SparkSession.

    local=True  -> runs on your machine using every core (local[*]).
    local=False -> lets the environment decide (e.g. Dataproc on GCP configures the cluster).
    """
    builder = (
        SparkSession.builder.appName(app_name)
        # When a month is reprocessed, replace only that month's partition, not the whole table.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # ANAC publishes wall-clock times with no time zone. TIMESTAMP_NTZ keeps them exactly as
        # written: no shift when collected to Python or loaded into BigQuery (becomes DATETIME),
        # and no corruption of times that fall in a DST gap (Brazil had DST until 2019).
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
    )
    if local:
        builder = (
            builder.master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")  # the default (200) is overkill on a laptop
            .config("spark.ui.showConsoleProgress", "false")
        )
    return builder.getOrCreate()
