from datetime import datetime

import pytest

from flights.gold import airline_punctuality, anac_crosscheck, route_ranking
from flights.quality import DataQualityError, check_quality

SCHEMA = (
    "ref_month string, airline string, line_type string, origin string, destination string, route string, "
    "scheduled_departure timestamp_ntz, actual_departure timestamp_ntz, status string, "
    "completed boolean, cancelled boolean, delayed boolean, departure_delay_min double, "
    "di_code string, has_schedule boolean, anac_departure_status string, delay_outlier boolean"
)
T = datetime(2026, 9, 1, 8, 0)


def flight(
    airline="AAA", delay: float = 0.0, cancelled=False, line_type="N", origin="SBGR", destination="SBRJ",
    scheduled=True, di_code="0", anac_status=None,
):
    completed = not cancelled
    delay_value = float(delay) if completed and scheduled else None
    return (
        "2026-09", airline, line_type, origin, destination, f"{origin}-{destination}",
        T if scheduled else None, T if completed else None, "CANCELADO" if cancelled else "REALIZADO",
        completed, cancelled, (delay_value > 15) if delay_value is not None else None, delay_value,
        di_code, scheduled, anac_status, delay_value is not None and not -180 < delay_value < 24 * 60,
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


def test_unscheduled_flights_out_of_punctuality(spark):
    # an extra flight has no schedule, so it cannot be on time or late: it must not count at all
    rows = [flight(delay=0), flight(scheduled=False, di_code="4")]
    result = airline_punctuality(spark.createDataFrame(rows, SCHEMA)).first()
    assert result.scheduled_flights == 1


def test_quality_allows_unscheduled_extra_flight(spark):
    df = spark.createDataFrame([flight(), flight(scheduled=False, di_code="4")], SCHEMA)
    assert check_quality(df)["regular_flight_without_schedule"] == 0


def test_quality_fails_on_regular_flight_without_schedule(spark):
    # the symptom of a missing "Partida Prevista" alias
    df = spark.createDataFrame([flight(scheduled=False, di_code="0")], SCHEMA)
    with pytest.raises(DataQualityError):
        check_quality(df)


def test_quality_fails_on_empty_data(spark):
    # zero rows means every rule "passes": that must not look like success
    with pytest.raises(DataQualityError, match="empty"):
        check_quality(spark.createDataFrame([], SCHEMA))


def test_anac_crosscheck(spark):
    rows = [
        flight(delay=-3, anac_status="Antecipado"),
        flight(delay=20, anac_status="Pontual"),  # on time for ANAC even though > 15 min
        flight(delay=30, anac_status="Pontual"),  # 30 is still on time
        flight(delay=31, anac_status="Pontual"),  # disagreement: 31 is "Atraso 30-60"
        flight(delay=300, anac_status="Atraso > 240"),
        flight(cancelled=True, anac_status=None),  # not completed: ignored
    ]
    result = {r.anac_departure_status: r for r in anac_crosscheck(spark.createDataFrame(rows, SCHEMA)).collect()}

    assert set(result) == {"Antecipado", "Pontual", "Atraso > 240"}
    assert result["Pontual"].flights == 3
    assert result["Pontual"].matching_flights == 2
    assert result["Pontual"].pct_agreement == pytest.approx(66.67)
    assert result["Antecipado"].pct_agreement == 100.0


def test_delay_outlier_out_of_delay_metrics(spark):
    # a "3 days late" flight still counts as completed, but must not move the delay metrics
    rows = [flight(delay=0), flight(delay=30), flight(delay=3 * 24 * 60)]
    result = airline_punctuality(spark.createDataFrame(rows, SCHEMA)).first()

    assert result.completed_flights == 3
    assert result.delay_outliers == 1
    assert result.pct_delayed == 50.0  # 1 of the 2 flights with a reliable delay
    assert result.avg_delay_min == 15.0  # (0 + 30) / 2, not ~1450
