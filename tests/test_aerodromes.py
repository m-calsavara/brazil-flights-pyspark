import pytest
from pyspark.sql import functions as F

from flights.aerodromes import coverage, read_registry, transform_aerodromes
from flights.gold import add_airport_info


@pytest.fixture
def aerodromes(spark, fixtures):
    return transform_aerodromes(read_registry(spark, str(fixtures / "aerodromes"))).cache()


def row(df, icao):
    return df.filter(F.col("icao") == icao).first()


def test_reads_latin1_and_skips_preamble(aerodromes):
    # 5 valid rows; the "Atualizado em" line and the invalid code are gone
    assert aerodromes.count() == 5
    gr = row(aerodromes, "SBGR")
    assert gr.airport_name == "Aeroporto Fictício A"  # accents decoded from Latin-1, not mojibake
    assert gr.city == "São Fictício"  # the city served, not the municipality


def test_state_comes_from_ciad(aerodromes):
    assert row(aerodromes, "SBGR").state == "SP"
    assert row(aerodromes, "SBRJ").state == "RJ"  # the UF column is empty for this one


def test_numbers_and_fallbacks(aerodromes):
    gr = row(aerodromes, "SBGR")
    assert gr.altitude_m == 750.0  # "750,0": decimal comma
    assert gr.latitude == pytest.approx(-23.43)
    assert row(aerodromes, "SBKP").city == "Cidade Fictícia E"  # no city served: falls back to the municipality


def test_join_keeps_flights_from_unknown_aerodromes(spark, aerodromes):
    flights = spark.createDataFrame(
        [("SBGR", "SBRJ"), ("SBKP", "SBMN")], "origin string, destination string"
    )
    joined = {(r.origin, r.destination): r for r in add_airport_info(flights, aerodromes).collect()}

    assert len(joined) == 2  # LEFT join: nothing dropped
    assert joined[("SBGR", "SBRJ")].destination_state == "RJ"
    assert joined[("SBKP", "SBMN")].destination_state is None  # SBMN is not in the registry
    assert coverage(flights, aerodromes) == pytest.approx(75.0)  # 3 of 4 endpoints known

