"""Silver layer: cleaning, typing and derived columns.

Each step is a small function that takes and returns a DataFrame.
That keeps the code easy to read and, above all, easy to test (see tests/).
"""

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from flights.columns import CANONICAL_COLUMNS, find_columns
from flights.config import DELAY_THRESHOLD_MIN, MAX_EARLY_DEPARTURE_MIN, MAX_LATE_DEPARTURE_MIN
from flights.tables import delta_table, is_table, last_operation, months_predicate, read_table, write_table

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

# Natural key of a flight, together with its departure time (scheduled, or actual when there is none).
# Used to remove duplicates AND as the MERGE key: MERGE needs every source row to match at most one
# target row, and the dedup guarantees exactly that.
KEY_COLUMNS = ["airline", "flight_number", "origin", "destination"]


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
    """Convert a string to a wall-clock timestamp (TIMESTAMP_NTZ) by trying each known format.

    ANAC publishes local times with no time zone. TIMESTAMP_NTZ keeps them exactly as written: no
    shift when collected to Python or loaded into BigQuery (becomes DATETIME). The explicit cast does
    not depend on spark.sql.timestampType, which Databricks serverless does not let us change; it is
    exact because the session runs in UTC (see spark.SESSION_SETTINGS)."""
    no_fraction = F.regexp_replace(F.col(column), r"\.\d+$", "")
    attempts = [F.try_to_timestamp(no_fraction, F.lit(fmt)) for fmt in TIMESTAMP_FORMATS]
    return F.coalesce(*attempts).cast("timestamp_ntz")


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
    metrics, which need a schedule.

    The same flight (airline + number + route + departure time, scheduled or else actual) may
    appear only once. Which copy survives is DETERMINISTIC (dropDuplicates keeps an arbitrary one):
      1. a copy whose file month (ref_month) is the month the flight departed: a flight around
         midnight at month end can be listed in two monthly files;
      2. otherwise the earliest file;
      3. then the full row content, so even different rows with the same key always resolve the same way.
    """
    departure = F.coalesce("scheduled_departure", "actual_departure")
    in_departure_month = F.col("ref_month") == F.date_format(departure, "yyyy-MM")
    window = Window.partitionBy(*KEY_COLUMNS, "_departure_key").orderBy(
        in_departure_month.desc(), F.col("ref_month").asc(), F.to_json(F.struct(*sorted(df.columns))).asc()
    )
    return (
        df.filter(F.col("airline").isNotNull() & departure.isNotNull())
        .withColumn("_departure_key", departure)
        .withColumn("_copy", F.row_number().over(window))
        .filter(F.col("_copy") == 1)
        .drop("_departure_key", "_copy")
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


def add_record_hash(df: DataFrame) -> DataFrame:
    """Fingerprint of every column. MERGE compares it to update only rows that really changed,
    so its metrics tell how many flights ANAC actually corrected when it republished a month."""
    return df.withColumn("record_hash", F.sha2(F.to_json(F.struct(*sorted(df.columns))), 256))


def merge_condition(months: list[str]) -> str:
    # <=> is null-safe equality (null <=> null is true); a flight number could be missing
    keys = [f"t.{c} <=> s.{c}" for c in KEY_COLUMNS]
    departure = (
        "coalesce(t.scheduled_departure, t.actual_departure) <=> coalesce(s.scheduled_departure, s.actual_departure)"
    )
    # filtering the target on the months lets Delta read only those partitions
    return " AND ".join([months_predicate(months, alias="t"), "t.ref_month = s.ref_month", *keys, departure])


def warn_cross_month_duplicates(existing: DataFrame, incoming: DataFrame, months: list[str]) -> int:
    """An incremental run deduplicates only inside the months it processes. A flight listed in two
    monthly files (around midnight at month end) can then exist in two months. Rare (1 flight in
    2025), so it is reported rather than resolved here: a full refresh applies the dedup rule."""
    departure = F.coalesce("scheduled_departure", "actual_departure").alias("_departure_key")
    keys = [*KEY_COLUMNS, "_departure_key"]
    others = existing.filter(f"NOT ({months_predicate(months)})").select(*KEY_COLUMNS, departure)
    n = incoming.select(*KEY_COLUMNS, departure).join(others, keys, "left_semi").count()
    if n:
        print(f"[silver] WARNING: {n} flight(s) of {', '.join(months)} also exist in another month; "
              "a full refresh (no --months) keeps one copy")
    return n


def merge_into_silver(spark: SparkSession, silver: DataFrame, target: str, months: list[str]) -> dict:
    """Upsert the given months: insert new flights, update changed ones, delete flights that
    disappeared from those months in the source (only inside those months: the rest is untouched)."""
    (
        delta_table(spark, target)
        .alias("t")
        .merge(silver.alias("s"), merge_condition(months))
        .whenMatchedUpdateAll(condition="t.record_hash <> s.record_hash")
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition=months_predicate(months, alias="t"))
        .execute()
    )
    m = last_operation(spark, target)["metrics"]
    counts = {
        "inserted": int(m.get("numTargetRowsInserted", 0)),
        "updated": int(m.get("numTargetRowsUpdated", 0)),
        "deleted": int(m.get("numTargetRowsDeleted", 0)),
    }
    print(f"[silver] MERGE {', '.join(months)}: {counts['inserted']:,} inserted, "
          f"{counts['updated']:,} updated, {counts['deleted']:,} deleted")
    return counts


def run_silver(spark: SparkSession, source: str, target: str, months: list[str] | None = None) -> DataFrame:
    """months=None -> full refresh; months=[...] -> MERGE those months into the existing table.
    Returns the Silver rows of the processed months (all rows on a full refresh), for the quality checks."""
    bronze = read_table(spark, source)
    if months is not None:
        bronze = bronze.filter(months_predicate(months))
    silver = add_record_hash(transform_silver(bronze))

    if months is None or not is_table(spark, target):
        write_table(silver, target)
    else:
        warn_cross_month_duplicates(read_table(spark, target), silver, months)
        merge_into_silver(spark, silver, target, months)

    result = read_table(spark, target)
    if months is not None:
        result = result.filter(months_predicate(months))
    print(f"[silver] {result.count():,} rows in {target}" + (f" for {', '.join(months)}" if months else ""))
    return result
