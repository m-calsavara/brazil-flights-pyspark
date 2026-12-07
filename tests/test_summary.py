import json
from functools import reduce

import pytest

from flights.aerodromes import read_registry, transform_aerodromes
from flights.bronze import read_vra_file
from flights.silver import transform_silver
from flights.summary import summarize_year


@pytest.fixture
def summary(spark, fixtures) -> dict:
    files = ["VRA_2026_09.csv", "VRA_2025_1.csv", "VRA_2025_03.csv"]
    dfs = [read_vra_file(spark, str(fixtures / n)) for n in files]
    silver = transform_silver(reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs))
    aerodromes = transform_aerodromes(read_registry(spark, str(fixtures / "aerodromes")))
    return summarize_year(silver, aerodromes, 2025)


def test_only_the_requested_year(summary):
    assert summary["silver_rows"] == 4  # 2025-01: 2 valid rows, 2025-03: 2 valid rows; 2026-09 is ignored
    assert [m["ref_month"] for m in summary["months"]] == ["2025-01", "2025-03"]


def test_yearly_rate_is_not_an_average_of_monthly_rates(summary):
    # In scope: Jan has 2 completed flights (1 delayed) -> 50%; Mar has 1 (delayed) -> 100%.
    # Averaging the monthly rates would give 75%; the right yearly figure is 2 of 3 flights.
    assert [m["pct_delayed"] for m in summary["months"]] == [50.0, 100.0]
    assert summary["overall"]["pct_delayed"] == pytest.approx(66.67)
    assert summary["overall"]["scheduled_flights"] == 3  # the unscheduled extra flight is out of scope


def test_summary_is_json_serializable(summary):
    assert json.loads(json.dumps(summary))["year"] == 2025


def test_states_from_registry(summary):
    # 2025 flights in scope leave from SBGR (x2, SP) and SBBR (DF); all are in the fictional registry
    states = {r["state"]: r["scheduled_flights"] for r in summary["states"]}
    assert states == {"SP": 2, "DF": 1}
    assert summary["aerodrome_coverage"]["pct_known_origin"] == 100.0
