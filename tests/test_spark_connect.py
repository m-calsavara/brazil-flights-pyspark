"""Databricks serverless compatibility: the file readers must work over Spark Connect."""

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    importlib.util.find_spec("grpc") is None, reason="needs pyspark[connect] (pip install -e '.[dev]')"
)


def test_readers_work_over_spark_connect(fixtures):
    script = Path(__file__).parent / "connect_check.py"
    result = subprocess.run(
        [sys.executable, str(script), str(fixtures)],
        capture_output=True,
        text=True,
        timeout=300,
        env={**os.environ, "PYSPARK_PYTHON": sys.executable},
    )
    assert result.returncode == 0, result.stderr[-3000:]
    # same row counts as the classic-session tests (test_bronze, test_aerodromes)
    assert "('VRA_2026_09.csv', 6)" in result.stdout
    assert "aerodromes=5" in result.stdout
