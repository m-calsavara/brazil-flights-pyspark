"""Yearly summary: the headline numbers of the README "Results" and of the project page (docs/).

The Gold tables are MONTHLY. Yearly figures must not be averages of monthly percentages (a quiet month
would weigh as much as a busy one), so they are aggregated again from Silver, with exactly the same
rules as Gold: same scope (filter_scope) and same metrics (punctuality_metrics, reliable()).

The result is a plain dict that is saved as JSON, small enough to ship with a static web page.
"""

from datetime import UTC, datetime

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from flights.config import DELAY_THRESHOLD_MIN
from flights.gold import add_airport_info, anac_delay_category, filter_scope, punctuality_metrics, reliable
from flights.spark import cached

MIN_AIRLINE_FLIGHTS = 10_000  # airlines with fewer scheduled flights in the year are left out
MIN_AIRPORT_FLIGHTS = 20_000  # scheduled departures in the year
MIN_ROUTE_FLIGHTS_YEAR = 1_000  # completed flights in the year
TOP_ROUTES = 8


def rows(df: DataFrame) -> list[dict]:
    """Collect a SMALL DataFrame as a list of dicts (fine here: summaries have tens of rows)."""
    return [r.asDict() for r in df.collect()]


def names(silver: DataFrame, key: str, name: str) -> DataFrame:
    """Most frequent name for each code (names can vary slightly between months)."""
    counted = silver.filter(F.col(name).isNotNull()).groupBy(key, name).count()
    window = Window.partitionBy(key).orderBy(F.desc("count"), name)
    return counted.withColumn("_rank", F.row_number().over(window)).filter("_rank = 1").select(key, name)


def overall(scope: DataFrame) -> dict:
    late_30 = reliable("departure_delay_min") > 30
    row = scope.agg(
        *punctuality_metrics(),
        F.round(100 * F.avg(late_30.cast("int")), 2).alias("pct_delayed_anac_30min"),
    ).first()
    return row.asDict()


def by_airline(scope: DataFrame) -> list[dict]:
    metrics = scope.groupBy("airline").agg(*punctuality_metrics())
    return rows(
        metrics.filter(F.col("scheduled_flights") >= MIN_AIRLINE_FLIGHTS)
        .join(names(scope, "airline", "airline_name"), "airline", "left")
        .orderBy("pct_delayed", "airline")  # the code breaks ties: same order on every run
    )


def by_month(scope: DataFrame) -> list[dict]:
    return rows(scope.groupBy("ref_month").agg(*punctuality_metrics()).orderBy("ref_month"))


def by_hour(scope: DataFrame) -> list[dict]:
    completed = scope.filter(F.col("completed"))
    return rows(
        completed.groupBy("scheduled_hour")
        .agg(
            F.count(F.lit(1)).alias("completed_flights"),
            F.round(100 * F.avg(reliable("delayed").cast("int")), 2).alias("pct_delayed"),
        )
        .orderBy("scheduled_hour")
    )


def by_weekday(scope: DataFrame) -> list[dict]:
    completed = scope.filter(F.col("completed"))
    return rows(
        completed.groupBy("weekday")  # 1 = Sunday ... 7 = Saturday
        .agg(
            F.count(F.lit(1)).alias("completed_flights"),
            F.round(100 * F.avg(reliable("delayed").cast("int")), 2).alias("pct_delayed"),
        )
        .orderBy("weekday")
    )


def by_airport(scope: DataFrame) -> list[dict]:
    """Name, city and state come from ANAC's aerodrome registry (add_airport_info)."""
    info = [F.col(f"origin_{c}").alias(c) for c in ["airport_name", "city", "state"]]
    return rows(
        scope.groupBy(F.col("origin").alias("airport"), *info)
        .agg(*punctuality_metrics())
        .filter(F.col("scheduled_flights") >= MIN_AIRPORT_FLIGHTS)
        .orderBy(F.desc("pct_delayed"), "airport")
    )


def by_state(scope: DataFrame) -> list[dict]:
    """Departure state. Flights from aerodromes missing from the registry are left out here
    (their count is reported in `aerodrome_coverage`)."""
    return rows(
        scope.filter(F.col("origin_state").isNotNull())
        .groupBy(F.col("origin_state").alias("state"))
        .agg(*punctuality_metrics())
        .orderBy(F.desc("pct_delayed"), "state")  # e.g. AM and AP tie at 13.92% in 2025
    )


def aerodrome_coverage(scope: DataFrame) -> dict:
    row = scope.agg(
        F.count(F.lit(1)).alias("flights"),
        F.count("origin_state").alias("with_known_origin"),
    ).first()
    return {**row.asDict(), "pct_known_origin": round(100 * row.with_known_origin / row.flights, 2)}


def routes(scope: DataFrame) -> dict:
    places = [F.col(c) for c in ["origin_city", "origin_state", "destination_city", "destination_state"]]
    metrics = scope.groupBy("route", "origin", "destination", *places).agg(*punctuality_metrics())
    eligible = metrics.filter(F.col("completed_flights") >= MIN_ROUTE_FLIGHTS_YEAR)
    return {
        "worst": rows(eligible.orderBy(F.desc("pct_delayed"), F.desc("completed_flights"), "route").limit(TOP_ROUTES)),
        "best": rows(eligible.orderBy("pct_delayed", F.desc("completed_flights"), "route").limit(TOP_ROUTES)),
    }


def anac_agreement(silver: DataFrame) -> dict:
    """Same check as the anac_crosscheck Gold table, for the whole year (every line type)."""
    checked = silver.filter(
        F.col("completed") & F.col("anac_departure_status").isNotNull() & F.col("departure_delay_min").isNotNull()
    )
    match = (anac_delay_category(F.col("departure_delay_min")) == F.col("anac_departure_status")).cast("int")
    row = checked.agg(F.count(F.lit(1)).alias("flights"), F.sum(match).alias("matching_flights")).first()
    pct = round(100 * row.matching_flights / row.flights, 2) if row.flights else None
    return {"flights": row.flights, "matching_flights": row.matching_flights, "pct_agreement": pct}


def summarize_year(silver: DataFrame, aerodromes: DataFrame, year: int) -> dict:
    """Every yearly figure in one dict. `silver` is the full Silver table; only `year` is kept.
    `aerodromes` is the Silver aerodrome registry (names, cities, states)."""
    year_rows = silver.filter(F.col("ref_month").startswith(f"{year}-"))
    with cached(add_airport_info(year_rows, aerodromes)) as silver_year, cached(filter_scope(silver_year)) as scope:
        return {
            "year": year,
            "generated_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
            "definitions": {
                "scope": "domestic passenger flights (line type N) with a scheduled time",
                "delayed": f"departure more than {DELAY_THRESHOLD_MIN} min after schedule, out of completed flights",
                "excluded_from_delay_metrics": "implausible delays (delay_outlier), still counted as completed",
            },
            "silver_rows": silver_year.count(),
            "overall": overall(scope),
            "airlines": by_airline(scope),
            "months": by_month(scope),
            "hours": by_hour(scope),
            "weekdays": by_weekday(scope),
            "airports": by_airport(scope),
            "states": by_state(scope),
            "aerodrome_coverage": aerodrome_coverage(scope),
            "routes": routes(scope),
            "anac_agreement": anac_agreement(silver_year),
        }
