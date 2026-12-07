"""Gold layer: aggregated tables that answer business questions.

Questions:
  1. Which airlines are most punctual, and which cancel the most?   -> airline_punctuality
  2. Which departure airports have the most delays?                  -> airport_punctuality
  3. At what hour and weekday do delays concentrate?                 -> delays_by_hour_weekday
  4. Which routes are the most problematic each month?               -> route_ranking
  5. Which states have the most delays?                              -> state_punctuality
Validation:
  6. Does our delay calculation agree with ANAC's own categories?    -> anac_crosscheck

Airport names, cities and states come from ANAC's aerodrome registry (aerodromes.py), joined here
by `add_airport_info`: Silver keeps only flights, so a new registry doesn't require reprocessing them.
"""

from collections.abc import Callable

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from flights.aerodromes import coverage
from flights.config import GOLD_LINE_TYPES, MIN_ROUTE_FLIGHTS
from flights.tables import read_table


def reliable(column: str) -> Column:
    """The column's value, or null for flights whose delay is an outlier (see is_delay_outlier).
    Aggregations such as avg and count(column) ignore nulls, so outliers simply drop out."""
    return F.when(~F.col("delay_outlier"), F.col(column))


def punctuality_metrics() -> list[Column]:
    """Metrics shared by several tables.
    Mind the denominators: % cancelled uses SCHEDULED flights; % delayed uses COMPLETED flights
    with a reliable delay. Outliers still count as completed flights: the flight happened,
    only its recorded time is doubtful."""
    completed = F.sum(F.col("completed").cast("int"))
    cancelled = F.sum(F.col("cancelled").cast("int"))
    delay = reliable("departure_delay_min")
    delayed = F.sum(reliable("delayed").cast("int"))
    return [
        F.count(F.lit(1)).alias("scheduled_flights"),
        completed.alias("completed_flights"),
        cancelled.alias("cancelled_flights"),
        F.sum(F.col("delay_outlier").cast("int")).alias("delay_outliers"),
        F.round(100 * cancelled / F.count(F.lit(1)), 2).alias("pct_cancelled"),
        F.round(100 * delayed / F.count(delay), 2).alias("pct_delayed"),
        F.round(F.avg(delay), 1).alias("avg_delay_min"),
        # the median is less sensitive to a few flights with huge delays
        F.round(F.percentile_approx(delay, 0.5), 1).alias("median_delay_min"),
    ]


def filter_scope(silver: DataFrame) -> DataFrame:
    """Domestic passenger flights that had a schedule (punctuality needs a scheduled time)."""
    return silver.filter(F.col("line_type").isin(GOLD_LINE_TYPES) & F.col("has_schedule"))


def airline_punctuality(silver: DataFrame) -> DataFrame:
    return (
        filter_scope(silver)
        .groupBy("ref_month", "airline")
        .agg(*punctuality_metrics())
        .orderBy("ref_month", F.desc("scheduled_flights"))
    )


AIRPORT_INFO = ["airport_name", "city", "state", "latitude", "longitude"]


def add_airport_info(flights: DataFrame, aerodromes: DataFrame) -> DataFrame:
    """Add origin_* and destination_* columns (name, city, state, coordinates) from the registry.
    LEFT joins: a flight from an aerodrome missing from the registry is kept, with nulls.
    The registry is small, so Spark broadcasts it (no shuffle of the flights)."""
    for side in ["origin", "destination"]:
        info = aerodromes.select(
            F.col("icao").alias(side), *[F.col(c).alias(f"{side}_{c}") for c in AIRPORT_INFO]
        )
        flights = flights.join(F.broadcast(info), side, "left")
    return flights


def airport_punctuality(silver: DataFrame) -> DataFrame:
    """One row per month and departure airport. Expects add_airport_info to have run."""
    return (
        filter_scope(silver)
        .groupBy(
            "ref_month",
            F.col("origin").alias("airport"),
            *[F.col(f"origin_{c}").alias(c) for c in AIRPORT_INFO],
        )
        .agg(*punctuality_metrics())
        .orderBy("ref_month", F.desc("scheduled_flights"))
    )


def state_punctuality(silver: DataFrame) -> DataFrame:
    """One row per month and departure state. Flights from aerodromes outside the registry
    land in state = null (kept, not hidden: the row shows how many there are)."""
    return (
        filter_scope(silver)
        .groupBy("ref_month", F.col("origin_state").alias("state"))
        .agg(*punctuality_metrics())
        .orderBy("ref_month", F.desc("scheduled_flights"))
    )


def delays_by_hour_weekday(silver: DataFrame) -> DataFrame:
    return (
        filter_scope(silver)
        .filter(F.col("completed"))
        .groupBy("weekday", "scheduled_hour")
        .agg(
            F.count(F.lit(1)).alias("completed_flights"),
            F.round(100 * F.avg(reliable("delayed").cast("int")), 2).alias("pct_delayed"),
            F.round(F.avg(reliable("departure_delay_min")), 1).alias("avg_delay_min"),
        )
        .orderBy("weekday", "scheduled_hour")
    )


def route_ranking(silver: DataFrame, min_flights: int = MIN_ROUTE_FLIGHTS) -> DataFrame:
    """Monthly ranking of routes with the highest % of delays, using a window function.
    Only routes with a minimum volume qualify, so rare routes don't dominate the ranking."""
    by_route = (
        filter_scope(silver)
        .groupBy("ref_month", "route", "origin", "destination")
        .agg(*punctuality_metrics())
        .filter(F.col("completed_flights") >= min_flights)
    )
    window = Window.partitionBy("ref_month").orderBy(F.desc("pct_delayed"), F.desc("completed_flights"))
    return by_route.withColumn("rank", F.row_number().over(window)).orderBy("ref_month", "rank")


def anac_delay_category(delay: Column) -> Column:
    """ANAC's departure category, rebuilt from OUR delay in minutes.
    Boundaries inferred from the 2025 data: < 0 early, 0-30 on time, then 30-60, 60-120, 120-240, > 240.
    Note that ANAC counts up to 30 min as on time, while our `delayed` flag uses 15 min."""
    return (
        F.when(delay < 0, "Antecipado")
        .when(delay <= 30, "Pontual")
        .when(delay <= 60, "Atraso 30-60")
        .when(delay <= 120, "Atraso 60-120")
        .when(delay <= 240, "Atraso 120-240")
        .otherwise("Atraso > 240")
    )


def anac_crosscheck(silver: DataFrame) -> DataFrame:
    """Validation table: how often our delay calculation lands in the same category ANAC published.
    Covers every line type, because it checks the calculation, not a business question."""
    checked = silver.filter(
        F.col("completed") & F.col("anac_departure_status").isNotNull() & F.col("departure_delay_min").isNotNull()
    ).withColumn("match", anac_delay_category(F.col("departure_delay_min")) == F.col("anac_departure_status"))
    return (
        checked.groupBy("ref_month", "anac_departure_status")
        .agg(
            F.count(F.lit(1)).alias("flights"),
            F.sum(F.col("match").cast("int")).alias("matching_flights"),
            F.round(100 * F.avg(F.col("match").cast("int")), 2).alias("pct_agreement"),
            F.min("departure_delay_min").alias("min_delay_min"),
            F.percentile_approx("departure_delay_min", 0.5).alias("median_delay_min"),
            F.max("departure_delay_min").alias("max_delay_min"),
        )
        .orderBy("ref_month", "median_delay_min")
    )


GOLD_TABLES: dict[str, Callable[[DataFrame], DataFrame]] = {
    "airline_punctuality": airline_punctuality,
    "airport_punctuality": airport_punctuality,
    "delays_by_hour_weekday": delays_by_hour_weekday,
    "route_ranking": route_ranking,
    "state_punctuality": state_punctuality,
    "anac_crosscheck": anac_crosscheck,
}


def run_gold(spark: SparkSession, source: str, aerodromes: str, target_for: Callable[[str], str]) -> None:
    """source: Silver flights; aerodromes: Silver aerodrome registry;
    target_for: function that takes a table name and returns its path (Paths.gold)."""
    registry = read_table(spark, aerodromes)
    flights = read_table(spark, source)
    coverage(filter_scope(flights), registry)
    # read once per table: caching avoids re-reading and re-joining
    silver = add_airport_info(flights, registry).cache()
    for name, build in GOLD_TABLES.items():
        table = build(silver)
        # Gold tables are small: a single file is easier to load into BigQuery or open with pandas.
        # Plain Parquet on purpose (not Delta): see tables.py
        table.coalesce(1).write.mode("overwrite").parquet(target_for(name))
        print(f"[gold] {name}: {table.count():,} rows")
    silver.unpersist()
