from datetime import datetime

import pytest

from flights.gold import airline_punctuality, route_ranking
from flights.quality import DataQualityError, check_quality

SCHEMA = (
    "ref_month string, airline string, line_type string, origin string, destination string, route string, "
    "scheduled_departure timestamp, actual_departure timestamp, status string, "
    "completed boolean, cancelled boolean, delayed boolean, departure_delay_min double"
)
T = datetime(2026, 9, 1, 8, 0)


def flight(airline="AAA", delay: float = 0.0, cancelled=False, line_type="N", origin="SBGR", destination="SBRJ"):
    completed = not cancelled
    return (
        "2026-09", airline, line_type, origin, destination, f"{origin}-{destination}",
        T, T if completed else None, "CANCELADO" if cancelled else "REALIZADO",
        completed, cancelled, (delay > 15) if completed else None, float(delay) if completed else None,
    )


def test_airline_punctuality(spark):
    rows = [flight(delay=0), flight(delay=30), flight(delay=5), flight(cancelled=True), flight(line_type="C", delay=99)]
    result = airline_punctuality(spark.createDataFrame(rows, SCHEMA)).first()

    assert result.scheduled_flights == 4  # cargo flight (line type C) is out of scope
    assert result.completed_flights == 3
    assert result.pct_cancelled == 25.0  # 1 of 4 scheduled
    assert result.pct_delayed == pytest.approx(33.33)  # 1 of 3 completed
    assert result.avg_delay_min == pytest.approx(11.7)


def test_route_ranking_respects_min_volume(spark):
    rows = [flight(delay=60, origin="SBBR", destination="SBSV")] * 3 + [flight(delay=20)] * 2 + [flight(delay=0)] * 3
    df = spark.createDataFrame(rows, SCHEMA)

    ranking = route_ranking(df, min_flights=3).collect()
    assert [r.route for r in ranking] == ["SBBR-SBSV", "SBGR-SBRJ"]
    assert [r.rank for r in ranking] == [1, 2]

    assert [r.route for r in route_ranking(df, min_flights=4).collect()] == ["SBGR-SBRJ"]


def test_quality_passes(spark):
    df = spark.createDataFrame([flight(), flight(cancelled=True)], SCHEMA)
    assert check_quality(df)["null_airline"] == 0


def test_quality_fails_on_critical_rule(spark):
    df = spark.createDataFrame([flight(airline=None)], SCHEMA)
    with pytest.raises(DataQualityError):
        check_quality(df)
