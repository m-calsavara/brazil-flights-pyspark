"""End-to-end test: runs the whole pipeline in a temporary folder."""

import shutil

import pytest
from pyspark.sql import functions as F

from flights.aerodromes import run_aerodromes
from flights.bronze import run_bronze
from flights.config import Paths
from flights.gold import GOLD_TABLES, run_gold
from flights.silver import run_silver
from flights.tables import last_operation, read_table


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


def republish_march(raw):
    """Simulate ANAC republishing 2025-03: flight 1101 corrected, Z1102 removed, 1104 added."""
    path = raw / "VRA_2025_03.csv"
    lines = path.read_text(encoding="utf-8").splitlines()
    header, rows = lines[0], lines[1:]
    rows = [r for r in rows if ";Z1102;" not in r]
    rows = [r.replace("10/03/2025 07:20", "10/03/2025 07:50") if ";1101;" in r else r for r in rows]
    rows.append(rows[0].replace(";1101;", ";1104;").replace("10/03/2025", "12/03/2025"))
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")


def test_incremental_month_merge(spark, paths, tmp_path):
    run_bronze(spark, paths.raw, paths.bronze)
    run_silver(spark, paths.bronze, paths.silver)
    others_before = read_table(spark, paths.silver).filter("ref_month <> '2025-03'").collect()

    republish_march(tmp_path / "raw" / "vra")
    assert run_bronze(spark, paths.raw, paths.bronze, months=["2025-03"]) == 3  # 3 rows in the new file
    march = run_silver(spark, paths.bronze, paths.silver, months=["2025-03"])

    assert last_operation(spark, paths.silver)["operation"] == "MERGE"
    metrics = last_operation(spark, paths.silver)["metrics"]
    assert int(metrics["numTargetRowsInserted"]) == 1  # 1104
    assert int(metrics["numTargetRowsUpdated"]) == 1  # 1101 only: unchanged rows are not rewritten
    assert int(metrics["numTargetRowsDeleted"]) == 1  # Z1102
    assert {r.flight_number for r in march.collect()} == {"1101", "1104"}
    assert march.filter("flight_number = '1101'").first().departure_delay_min == 50

    # the other months were not touched, and time travel still shows the old 1101
    assert sorted(read_table(spark, paths.silver).filter("ref_month <> '2025-03'").collect()) == sorted(others_before)
    before = spark.read.format("delta").option("versionAsOf", 0).load(paths.silver)
    assert before.filter("flight_number = '1101'").first().departure_delay_min == 20


def test_incremental_rerun_changes_nothing(spark, paths):
    run_bronze(spark, paths.raw, paths.bronze)
    run_silver(spark, paths.bronze, paths.silver)
    run_bronze(spark, paths.raw, paths.bronze, months=["2025-03"])
    run_silver(spark, paths.bronze, paths.silver, months=["2025-03"])
    metrics = last_operation(spark, paths.silver)["metrics"]
    assert (metrics["numTargetRowsInserted"], metrics["numTargetRowsUpdated"], metrics["numTargetRowsDeleted"]) == (
        "0",
        "0",
        "0",
    )


def test_incremental_warns_about_cross_month_duplicates(spark, paths, capsys):
    from flights.silver import warn_cross_month_duplicates

    run_bronze(spark, paths.raw, paths.bronze)
    silver = run_silver(spark, paths.bronze, paths.silver)
    # pretend flight 1101 (March) also arrived in the January file
    incoming = silver.filter("flight_number = '1101'").withColumn("ref_month", F.lit("2025-01"))
    assert warn_cross_month_duplicates(silver, incoming, ["2025-01"]) == 1
    assert "also exist in another month" in capsys.readouterr().out


def test_pipeline_with_catalog_tables(spark, paths, tmp_path):
    """Databricks mode: layers are catalog tables (schema.table) instead of folders. Locally the
    schema lives in Spark's built-in catalog; on Databricks it is a Unity Catalog schema."""
    schema = "flights_test"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema} LOCATION '{tmp_path / 'warehouse'}'")
    try:
        tables = Paths(paths.base, tables=schema)
        assert tables.silver == "flights_test.silver_flights"
        assert tables.raw == paths.raw  # raw CSVs stay files

        run_bronze(spark, tables.raw, tables.bronze)
        run_silver(spark, tables.bronze, tables.silver)
        run_aerodromes(spark, tables.raw_aerodromes, tables.silver_aerodromes)
        run_gold(spark, tables.silver, tables.silver_aerodromes, tables.gold)
        assert spark.read.table("flights_test.gold_airline_punctuality").filter("airline = 'AAA'").count() > 0

        republish_march(tmp_path / "raw" / "vra")
        run_bronze(spark, tables.raw, tables.bronze, months=["2025-03"])
        run_silver(spark, tables.bronze, tables.silver, months=["2025-03"])
        assert last_operation(spark, tables.silver)["operation"] == "MERGE"
        assert spark.sql(f"SELECT * FROM {tables.silver} VERSION AS OF 0").count() == 9
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
