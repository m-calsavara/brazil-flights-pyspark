from datetime import datetime
from functools import reduce

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampNTZType

from flights.bronze import read_vra_file
from flights.silver import to_timestamp, transform_silver


@pytest.fixture
def silver(spark, fixtures):
    """Bronze of both test files (old and new formats) run through Silver."""
    dfs = [read_vra_file(spark, str(fixtures / n)) for n in ["VRA_2026_09.csv", "VRA_2025_1.csv"]]
    bronze = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
    return transform_silver(bronze).cache()


def flight(df, number, month):
    return df.filter((F.col("flight_number") == number) & (F.col("ref_month") == month)).first()


@pytest.mark.parametrize(
    "text, expected",
    [
        ("2026-09-11 16:30:00.100000000", datetime(2026, 9, 11, 16, 30)),
        ("2026-09-11 16:30:00", datetime(2026, 9, 11, 16, 30)),
        ("2026-09-11 16:30", datetime(2026, 9, 11, 16, 30)),
        ("05/01/2025 08:00", datetime(2025, 1, 5, 8, 0)),  # January 5th, NOT May 1st
        # 2018-11-04 00:30 did not exist in Sao Paulo (DST jumped 00:00 -> 01:00); must not shift
        ("04/11/2018 00:30", datetime(2018, 11, 4, 0, 30)),
        ("garbage", None),
        (None, None),
    ],
)
def test_to_timestamp(spark, text, expected):
    df = spark.createDataFrame([(text,)], "value string")
    assert df.select(to_timestamp("value").alias("ts")).first().ts == expected


def test_to_timestamp_has_no_time_zone(spark):
    # wall-clock semantics: the result must not depend on the machine's or session's time zone
    df = spark.createDataFrame([("2026-09-11 16:30",)], "value string")
    assert isinstance(df.select(to_timestamp("value")).schema[0].dataType, TimestampNTZType)


def test_canonical_columns_across_formats(silver):
    # the two files use different column names but end up in the same fields
    months = {r.ref_month for r in silver.select("ref_month").distinct().collect()}
    assert months == {"2025-01", "2026-09"}
    assert silver.filter(F.col("origin").isNull() | F.col("airline").isNull()).count() == 0


def test_drops_duplicates_and_invalid_rows(silver):
    # 6 rows in the new file (1 duplicate) + 3 in the old one (1 without airline) = 7 valid
    assert silver.count() == 7


def test_status_normalized(silver):
    cancelled = silver.filter("cancelled").collect()
    assert len(cancelled) == 1
    assert cancelled[0].flight_number == "1003"
    # 'Realizado' (old format) must also become REALIZADO
    assert silver.filter((F.col("ref_month") == "2025-01") & F.col("completed")).count() == 2


def test_delay_calculation(silver):
    late = flight(silver, "1002", "2026-09")
    assert late.departure_delay_min == 40
    assert late.arrival_delay_min == 45
    assert late.delayed is True

    early = flight(silver, "2001", "2025-01")
    assert early.departure_delay_min == -2
    assert early.delayed is False


def test_cancelled_flight_has_no_delay(silver):
    cancelled = silver.filter("cancelled").first()
    assert cancelled.departure_delay_min is None
    assert cancelled.actual_departure is None  # the text 'null' became a real null


def test_time_dimensions(silver):
    f = flight(silver, "1001", "2026-09")
    assert f.scheduled_hour == 8
    assert f.weekday == 3  # 2026-09-01 is a Tuesday (1 = Sunday)
    assert f.route == "SBGR-SBRJ"
