"""End-to-end test: runs the whole pipeline in a temporary folder."""

import shutil

import pytest

from flights.aerodromes import run_aerodromes
from flights.bronze import run_bronze
from flights.config import Paths
from flights.gold import GOLD_TABLES, run_gold
from flights.silver import run_silver


@pytest.fixture
def paths(fixtures, tmp_path) -> Paths:
    raw = tmp_path / "raw" / "vra"
    raw.mkdir(parents=True)
    for csv in fixtures.glob("*.csv"):
        shutil.copy(csv, raw)
    shutil.copytree(fixtures / "aerodromes", tmp_path / "raw" / "aerodromes")
    return Paths(str(tmp_path))


def test_full_pipeline(spark, paths):
    assert run_bronze(spark, paths.raw, paths.bronze) == 12
    assert run_silver(spark, paths.bronze, paths.silver).count() == 9
    run_aerodromes(spark, paths.raw_aerodromes, paths.silver_aerodromes)
    run_gold(spark, paths.silver, paths.silver_aerodromes, paths.gold)

    for table in GOLD_TABLES:
        spark.read.parquet(paths.gold(table))  # every Gold table must exist

    airlines = spark.read.parquet(paths.gold("airline_punctuality"))
    assert airlines.filter("airline = 'CCC'").count() == 0  # cargo only, out of Gold scope

    airports = spark.read.parquet(paths.gold("airport_punctuality"))
    gru = airports.filter("airport = 'SBGR'").first()
    assert (gru.city, gru.state) == ("São Fictício", "SP")  # enriched from the registry

    states = {(r.ref_month, r.state): r for r in spark.read.parquet(paths.gold("state_punctuality")).collect()}
    assert states[("2026-09", "SP")].scheduled_flights == 2  # AAA 1001 and 1002 leave from SBGR
    assert states[("2026-09", "DF")].scheduled_flights == 1  # BBB 2001 (its duplicate was removed)


def test_missing_aerodrome_registry_is_explained(spark, tmp_path):
    with pytest.raises(FileNotFoundError, match="--aerodromes"):
        run_aerodromes(spark, str(tmp_path / "nothing"), str(tmp_path / "out"))


def test_rerun_does_not_duplicate(spark, paths):
    """Running Bronze twice must give the same result (idempotent pipeline)."""
    run_bronze(spark, paths.raw, paths.bronze)
    assert run_bronze(spark, paths.raw, paths.bronze) == 12
