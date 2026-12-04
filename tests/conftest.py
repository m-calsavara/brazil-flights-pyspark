from pathlib import Path

import pytest

from flights.spark import create_spark

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def spark():
    """A single SparkSession for every test (creating one is slow)."""
    session = create_spark("tests", local=True)
    yield session
    session.stop()


@pytest.fixture
def fixtures() -> Path:
    return FIXTURES
