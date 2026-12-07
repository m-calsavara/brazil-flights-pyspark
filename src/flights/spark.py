"""SparkSession factory."""

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_spark(app_name: str = "brazil-flights", local: bool = True) -> SparkSession:
    """Create (or reuse) a SparkSession with Delta Lake enabled.

    local=True  -> runs on your machine using every core (local[*]). The Delta jars are fetched
                   from Maven by configure_spark_with_delta_pip (cached after the first run; the
                   Docker image downloads them at build time).
    local=False -> lets the environment decide (e.g. Dataproc on GCP configures the cluster).
                   Dataproc has no internet access, so the Delta jars are passed with --jars
                   (see gcp/03_run_pipeline.sh) instead of being downloaded here.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        # Delta Lake: SQL extensions (MERGE, DESCRIBE HISTORY...) and the catalog for Delta tables
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # No session-wide dynamic partition overwrite: Delta tables replace months explicitly
        # (replaceWhere, see tables.py), and Gold tables are small and rewritten in full.
        # ANAC publishes wall-clock times with no time zone. TIMESTAMP_NTZ keeps them exactly as
        # written: no shift when collected to Python or loaded into BigQuery (becomes DATETIME),
        # and no corruption of times that fall in a DST gap (Brazil had DST until 2019).
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
    )
    if local:
        builder = configure_spark_with_delta_pip(
            builder.master("local[*]")
            .config("spark.sql.shuffle.partitions", "8")  # the default (200) is overkill on a laptop
            .config("spark.ui.showConsoleProgress", "false")
        )
    return builder.getOrCreate()
