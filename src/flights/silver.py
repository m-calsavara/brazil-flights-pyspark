"""Silver layer: cleaning, typing and derived columns.

Each step is a small function that takes and returns a DataFrame.
That keeps the code easy to read and, above all, easy to test (see tests/).
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.columns import CANONICAL_COLUMNS, find_columns
from flights.config import DELAY_THRESHOLD_MIN, MAX_EARLY_DEPARTURE_MIN, MAX_LATE_DEPARTURE_MIN

NULL_MARKERS = ["", "null", "NULL", "N/A", "n/a", "NA"]

# ANAC has published dates as dd/MM/yyyy and, in newer files, as ISO (yyyy-MM-dd),
# sometimes with 9 fractional-second digits. We try EXPLICIT formats in order:
# we never "guess" whether the first number is the day or the month.
TIMESTAMP_FORMATS = [
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd HH:mm",
    "dd/MM/yyyy HH:mm:ss",
    "dd/MM/yyyy HH:mm",
]

TIMESTAMP_COLUMNS = ["scheduled_departure", "actual_departure", "scheduled_arrival", "actual_arrival"]


def select_columns(df: DataFrame) -> DataFrame:
    """Merge the source name variants into one canonical column.
    coalesce takes the first non-null value among the variants present;
    if no variant exists, the column becomes null."""
    selection = []
    for canonical in CANONICAL_COLUMNS:
        present = find_columns(df.columns, canonical)
        column = F.coalesce(*[F.col(c) for c in present]) if present else F.lit(None).cast("string")
        selection.append(column.alias(canonical))
    return df.select(*selection, "ref_month")


def clean_strings(df: DataFrame) -> DataFrame:
    """Trim whitespace, turn empty markers ('null', 'N/A'...) into real nulls
    and upper-case code columns."""
    for c in CANONICAL_COLUMNS:
        value = F.trim(F.col(c))
        df = df.withColumn(c, F.when(value.isin(NULL_MARKERS), None).otherwise(value))
    for c in ["airline", "line_type", "origin", "destination"]:
        df = df.withColumn(c, F.upper(F.col(c)))
    return df


def to_timestamp(column: str) -> Column:
    """Convert a string to timestamp by trying each known format."""
    no_fraction = F.regexp_replace(F.col(column), r"\.\d+$", "")
    attempts = [F.try_to_timestamp(no_fraction, F.lit(fmt)) for fmt in TIMESTAMP_FORMATS]
    return F.coalesce(*attempts)


def cast_timestamps(df: DataFrame) -> DataFrame:
    for c in TIMESTAMP_COLUMNS:
        df = df.withColumn(c, to_timestamp(c))
    return df


def normalize_status(df: DataFrame) -> DataFrame:
    """'Realizado', 'REALIZADO', 'CANCELADO'... -> boolean flags.
    Status values stay in Portuguese because that is how the source publishes them."""
    status = F.upper(F.translate(F.col("status"), "ÁÀÂÃÉÊÍÓÔÕÚÇáàâãéêíóôõúç", "AAAAEEIOOOUCaaaaeeiooouc"))
    return (
        df.withColumn("status", status)
        .withColumn("completed", F.col("status") == "REALIZADO")
        .withColumn("cancelled", F.col("status") == "CANCELADO")
    )


def minutes_between(start: str, end: str) -> Column:
    return (F.unix_timestamp(end) - F.unix_timestamp(start)) / 60


def is_delay_outlier(delay: Column) -> Column:
    """True when a departure delay is implausible (see config). Null delay -> False.
    Inclusive limits: exactly -1440 min ("same time, previous day") is a typical date typo."""
    implausible = (delay <= -MAX_EARLY_DEPARTURE_MIN) | (delay >= MAX_LATE_DEPARTURE_MIN)
    return F.coalesce(implausible, F.lit(False))


def compute_delays(df: DataFrame) -> DataFrame:
    """Delay in minutes (negative = early). Only meaningful for completed flights
    that had a scheduled time (has_schedule); otherwise the delay stays null."""
    return (
        df.withColumn("has_schedule", F.col("scheduled_departure").isNotNull())
        .withColumn(
            "departure_delay_min",
            F.when(F.col("completed"), minutes_between("scheduled_departure", "actual_departure")),
        )
        .withColumn(
            "arrival_delay_min",
            F.when(F.col("completed"), minutes_between("scheduled_arrival", "actual_arrival")),
        )
        .withColumn("delayed", F.col("departure_delay_min") > DELAY_THRESHOLD_MIN)
        # Silver keeps the value as published; Gold decides what to do with it
        .withColumn("delay_outlier", is_delay_outlier(F.col("departure_delay_min")))
        .withColumn(
            "actual_duration_min",
            F.when(F.col("completed"), minutes_between("actual_departure", "actual_arrival")),
        )
    )


def add_time_dimensions(df: DataFrame) -> DataFrame:
    """Columns that make analysis by day, hour and weekday easy.
    Date and weekday fall back to the actual departure for flights without a schedule."""
    departure = F.coalesce("scheduled_departure", "actual_departure")
    return (
        df.withColumn("flight_date", F.to_date(departure))
        .withColumn("scheduled_hour", F.hour("scheduled_departure"))
        # dayofweek: 1 = Sunday ... 7 = Saturday
        .withColumn("weekday", F.dayofweek(departure))
        .withColumn("route", F.concat_ws("-", "origin", "destination"))
    )


def drop_invalid_and_duplicates(df: DataFrame) -> DataFrame:
    """A flight needs an airline and at least one departure time (scheduled or actual).

    Non-regular operations (DI code != 0, e.g. extra flights) are completed WITHOUT a scheduled
    time. They are real flights, so Silver keeps them; Gold leaves them out of punctuality
    metrics, which need a schedule. The same flight (airline + number + route + departure time,
    scheduled or else actual) may appear only once."""
    departure = F.coalesce("scheduled_departure", "actual_departure")
    return (
        df.filter(F.col("airline").isNotNull() & departure.isNotNull())
        .withColumn("_departure_key", departure)
        .dropDuplicates(["airline", "flight_number", "origin", "destination", "_departure_key"])
        .drop("_departure_key")
    )


def transform_silver(bronze: DataFrame) -> DataFrame:
    """Chain every step. This is the function the tests exercise end to end."""
    return (
        bronze.transform(select_columns)
        .transform(clean_strings)
        .transform(cast_timestamps)
        .transform(normalize_status)
        .transform(drop_invalid_and_duplicates)
        .transform(compute_delays)
        .transform(add_time_dimensions)
    )


def run_silver(spark: SparkSession, source: str, target: str) -> DataFrame:
    silver = transform_silver(spark.read.parquet(source))
    silver.write.mode("overwrite").partitionBy("ref_month").parquet(target)
    result = spark.read.parquet(target)
    print(f"[silver] {result.count():,} rows written to {target}")
    return result
