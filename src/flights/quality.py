"""Data quality checks for the Silver layer.

Each rule counts how many rows violate it. "Critical" rules stop the pipeline;
the others only show up in the report. In bigger projects, tools like
Great Expectations or Soda do this; here it stays simple and explicit.
"""

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass
class Rule:
    name: str
    violation: Column  # condition that identifies a BAD row
    critical: bool = False


def default_rules() -> list[Rule]:
    # A function (not a constant) because Spark columns can only be built
    # once a SparkSession exists.
    return [
        Rule("null_airline", F.col("airline").isNull(), critical=True),
        # Non-regular flights (DI != 0) may lack a schedule; regular ones (DI 0) never should.
        # If this fires, a source column for "Partida Prevista" is probably missing from ALIASES.
        Rule(
            "regular_flight_without_schedule",
            (F.col("di_code") == "0") & F.col("scheduled_departure").isNull(),
            critical=True,
        ),
        # Only scheduled flights: unscheduled ones include what look like returns to the origin (DI 3 in
        # the 2025 data, median duration ~25 min; ANAC doesn't document DI codes), where origin == destination.
        Rule("origin_equals_destination", F.col("has_schedule") & (F.col("origin") == F.col("destination"))),
        Rule(
            "invalid_icao_code",
            ~F.col("origin").rlike("^[A-Z0-9]{4}$") | ~F.col("destination").rlike("^[A-Z0-9]{4}$"),
        ),
        Rule("completed_without_actual_departure", F.col("completed") & F.col("actual_departure").isNull()),
        # Date typos and real multi-day delays (limits in config.py); Gold excludes them from delay metrics
        Rule("implausible_delay", F.col("delay_outlier")),
        Rule(
            "unknown_status",
            ~F.col("status").isin("REALIZADO", "CANCELADO") | F.col("status").isNull(),
        ),
    ]


class DataQualityError(Exception):
    pass


def check_quality(df: DataFrame, rules: list[Rule] | None = None) -> dict[str, int]:
    """Evaluate every rule in a single pass over the data (one aggregation)."""
    rules = rules or default_rules()
    aggregations = [F.sum(F.when(r.violation, 1).otherwise(0)).alias(r.name) for r in rules]
    row = df.agg(F.count(F.lit(1)).alias("_total"), *aggregations).first()
    total = row["_total"]
    report = {r.name: int(row[r.name] or 0) for r in rules}

    print(f"[quality] {total:,} rows checked")
    for r in rules:
        n = report[r.name]
        pct = 100 * n / total if total else 0
        level = "CRITICAL" if r.critical else "warning"
        status = "ok" if n == 0 else f"{n:,} ({pct:.2f}%)"
        print(f"  - {r.name:<36} [{level}] {status}")

    # Silver drops rows without an airline BEFORE these checks, so a missing alias would leave
    # zero rows and every rule would "pass". An empty dataset is itself a critical failure.
    if total == 0:
        raise DataQualityError("No rows to check: Silver is empty")
    failures = [r.name for r in rules if r.critical and report[r.name] > 0]
    if failures:
        raise DataQualityError(f"Critical rules violated: {failures}")
    return report
