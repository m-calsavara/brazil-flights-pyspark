from datetime import date, datetime
from functools import reduce

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampNTZType

from flights.bronze import read_vra_file
from flights.silver import is_delay_outlier, to_timestamp, transform_silver


@pytest.fixture
def silver(spark, fixtures):
    """Bronze of every test file (three formats) run through Silver."""
    files = ["VRA_2026_09.csv", "VRA_2025_1.csv", "VRA_2025_03.csv"]
    dfs = [read_vra_file(spark, str(fixtures / n)) for n in files]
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
    assert months == {"2025-01", "2025-03", "2026-09"}
    assert silver.filter(F.col("origin").isNull() | F.col("airline").isNull()).count() == 0


def test_drops_duplicates_and_invalid_rows(silver):
    # 2026-09: 6 rows (1 duplicate) -> 5; 2025-01: 3 rows (1 without airline) -> 2;
    # 2025-03: 3 rows (1 without airline code) -> 2. Total: 9 valid
    assert silver.count() == 9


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


def test_airline_is_icao_code_not_name(silver):
    # the 2025 format also has "Empresa Aérea" (the airline NAME); it must never leak into `airline`
    airlines = {r.airline for r in silver.filter(F.col("ref_month") == "2025-03").collect()}
    assert airlines == {"AAA"}


def test_unscheduled_flight_is_kept(silver):
    # extra flight (DI 4): completed without a scheduled time. A real flight, so Silver keeps it.
    extra = flight(silver, "Z1102", "2025-03")
    assert extra.has_schedule is False
    assert extra.completed is True
    assert extra.departure_delay_min is None  # no schedule -> no delay
    assert extra.flight_date == date(2025, 3, 10)  # falls back to the actual departure
    assert extra.scheduled_hour is None


def test_anac_status_columns(silver):
    regular = flight(silver, "1101", "2025-03")
    assert regular.has_schedule is True
    assert regular.anac_departure_status == "Pontual"  # 20 min late: on time for ANAC (30 min)...
    assert regular.delayed is True  # ...but delayed for our 15-min rule


def test_delay_outlier_flag(silver):
    assert flight(silver, "1002", "2026-09").delay_outlier is False  # 40 min late: plausible
    assert flight(silver, "1003", "2026-09").delay_outlier is False  # cancelled: no delay, never an outlier


@pytest.mark.parametrize(
    "delay, expected",
    [
        (-1440.0, True),  # "same time, previous day": the classic date typo
        (-180.0, True),  # 3 h early: limit is inclusive
        (-179.0, False),
        (-25.0, False),  # a normal early departure
        (1439.0, False),  # long, but possible
        (1440.0, True),
        (44635.0, True),  # "31 days late": wrong month
        (None, False),  # cancelled flight: no delay, never an outlier
    ],
)
def test_is_delay_outlier(spark, delay, expected):
    df = spark.createDataFrame([(delay,)], "delay double")
    assert df.select(is_delay_outlier(F.col("delay")).alias("x")).first().x is expected


def test_cross_month_duplicate_resolved_deterministically(spark):
    # the same flight listed in two monthly files (departed 1 Aug 00:20): the August copy must win,
    # whatever the input order (dropDuplicates would keep an arbitrary one)
    from flights.silver import drop_invalid_and_duplicates

    schema = (
        "ref_month string, airline string, flight_number string, origin string, destination string, "
        "scheduled_departure timestamp_ntz, actual_departure timestamp_ntz"
    )
    rows = [
        ("2025-07", "AAA", "9", "SBGR", "SBRJ", None, datetime(2025, 8, 1, 0, 20)),
        ("2025-08", "AAA", "9", "SBGR", "SBRJ", None, datetime(2025, 8, 1, 0, 20)),
    ]
    for ordered in (rows, rows[::-1]):
        kept = drop_invalid_and_duplicates(spark.createDataFrame(ordered, schema)).collect()
        assert [r.ref_month for r in kept] == ["2025-08"]
