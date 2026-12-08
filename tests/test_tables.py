import pytest

from flights.tables import is_table_name, months_predicate


def test_months_predicate():
    assert months_predicate(["2025-02", "2025-01"]) == "ref_month IN ('2025-01', '2025-02')"
    assert months_predicate(["2025-01"], alias="t") == "t.ref_month IN ('2025-01')"


@pytest.mark.parametrize("months", [[], ["2025-1"], ["2025-01'; DROP TABLE x; --"]])
def test_months_predicate_rejects_bad_input(months):
    # the predicate is SQL text: anything that is not YYYY-MM must never reach it
    with pytest.raises(ValueError):
        months_predicate(months)


@pytest.mark.parametrize(
    "location, expected",
    [
        ("workspace.brazil_flights.silver_flights", True),  # Unity Catalog: catalog.schema.table
        ("brazil_flights.silver_flights", True),  # schema.table
        ("data/silver/flights", False),
        ("gs://bucket/silver/flights", False),
        ("/Volumes/workspace/brazil_flights/files/raw/vra", False),
        ("silver_flights", False),  # a bare name is ambiguous: never treated as a table
    ],
)
def test_is_table_name(location, expected):
    assert is_table_name(location) is expected
