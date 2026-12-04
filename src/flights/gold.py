"""Gold layer: aggregated tables that answer business questions.

Questions:
  1. Which airlines are most punctual, and which cancel the most?   -> airline_punctuality
  2. Which departure airports have the most delays?                  -> airport_punctuality
  3. At what hour and weekday do delays concentrate?                 -> delays_by_hour_weekday
  4. Which routes are the most problematic each month?               -> route_ranking
"""

from collections.abc import Callable

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from flights.config import GOLD_LINE_TYPES, MIN_ROUTE_FLIGHTS


def punctuality_metrics() -> list[Column]:
    """Metrics shared by several tables.
    Mind the denominators: % cancelled uses SCHEDULED flights; % delayed uses COMPLETED flights."""
    completed = F.sum(F.col("completed").cast("int"))
    cancelled = F.sum(F.col("cancelled").cast("int"))
    delayed = F.sum(F.col("delayed").cast("int"))
    return [
        F.count(F.lit(1)).alias("scheduled_flights"),
        completed.alias("completed_flights"),
        cancelled.alias("cancelled_flights"),
        F.round(100 * cancelled / F.count(F.lit(1)), 2).alias("pct_cancelled"),
        F.round(100 * delayed / completed, 2).alias("pct_delayed"),
        F.round(F.avg("departure_delay_min"), 1).alias("avg_delay_min"),
        # the median is less sensitive to a few flights with huge delays
        F.round(F.percentile_approx("departure_delay_min", 0.5), 1).alias("median_delay_min"),
    ]


def filter_scope(silver: DataFrame) -> DataFrame:
    return silver.filter(F.col("line_type").isin(GOLD_LINE_TYPES))


def airline_punctuality(silver: DataFrame) -> DataFrame:
    return (
        filter_scope(silver)
        .groupBy("ref_month", "airline")
        .agg(*punctuality_metrics())
        .orderBy("ref_month", F.desc("scheduled_flights"))
    )


def airport_punctuality(silver: DataFrame) -> DataFrame:
    return (
        filter_scope(silver)
        .groupBy("ref_month", F.col("origin").alias("airport"))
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
            F.round(100 * F.avg(F.col("delayed").cast("int")), 2).alias("pct_delayed"),
            F.round(F.avg("departure_delay_min"), 1).alias("avg_delay_min"),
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


GOLD_TABLES: dict[str, Callable[[DataFrame], DataFrame]] = {
    "airline_punctuality": airline_punctuality,
    "airport_punctuality": airport_punctuality,
    "delays_by_hour_weekday": delays_by_hour_weekday,
    "route_ranking": route_ranking,
}


def run_gold(spark: SparkSession, source: str, target_for: Callable[[str], str]) -> None:
    """target_for: function that takes a table name and returns its path (Paths.gold)."""
    silver = spark.read.parquet(source).cache()  # read 4 times: caching avoids re-reading from disk
    for name, build in GOLD_TABLES.items():
        table = build(silver)
        # Gold tables are small: a single file is easier to load into BigQuery or open with pandas
        table.coalesce(1).write.mode("overwrite").parquet(target_for(name))
        print(f"[gold] {name}: {table.count():,} rows")
    silver.unpersist()
