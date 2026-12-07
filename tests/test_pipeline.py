"""End-to-end test: runs the whole pipeline in a temporary folder."""

import shutil

import pytest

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
    return Paths(str(tmp_path))


def test_full_pipeline(spark, paths):
    assert run_bronze(spark, paths.raw, paths.bronze) == 12
    assert run_silver(spark, paths.bronze, paths.silver).count() == 9
    run_gold(spark, paths.silver, paths.gold)

    for table in GOLD_TABLES:
        spark.read.parquet(paths.gold(table))  # every Gold table must exist

    airlines = spark.read.parquet(paths.gold("airline_punctuality"))
    assert airlines.filter("airline = 'CCC'").count() == 0  # cargo only, out of Gold scope


def test_rerun_does_not_duplicate(spark, paths):
    """Running Bronze twice must give the same result (idempotent pipeline)."""
    run_bronze(spark, paths.raw, paths.bronze)
    assert run_bronze(spark, paths.raw, paths.bronze) == 12
