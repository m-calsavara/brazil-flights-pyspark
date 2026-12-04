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
        Rule("null_scheduled_departure", F.col("scheduled_departure").isNull(), critical=True),
        Rule("origin_equals_destination", F.col("origin") == F.col("destination")),
        Rule(
            "invalid_icao_code",
            ~F.col("origin").rlike("^[A-Z0-9]{4}$") | ~F.col("destination").rlike("^[A-Z0-9]{4}$"),
        ),
        Rule("completed_without_actual_departure", F.col("completed") & F.col("actual_departure").isNull()),
        # A difference above 24 h is almost always a typo in the date
        Rule("delay_over_24h", F.abs(F.col("departure_delay_min")) > 24 * 60),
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

    failures = [r.name for r in rules if r.critical and report[r.name] > 0]
    if failures:
        raise DataQualityError(f"Critical rules violated: {failures}")
    return report
