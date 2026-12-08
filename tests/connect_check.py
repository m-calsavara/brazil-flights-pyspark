"""Run by test_spark_connect.py in its own process (a Spark Connect session cannot share a process
with the classic session the other tests use).

Spark Connect is the client-server protocol behind Databricks serverless: no RDD API, no
sparkContext, no JVM access. Reading the source files through it proves that Bronze and the
aerodrome reader don't depend on any of those. Delta itself is not exercised here: Databricks
provides it natively, while the open-source Delta Connect plugin is still a preview.
"""

import sys

from pyspark.sql import SparkSession

from flights.aerodromes import read_registry, transform_aerodromes
from flights.bronze import list_csv_files, read_vra_file
from flights.spark import SESSION_SETTINGS, cached

fixtures = sys.argv[1]
builder = SparkSession.builder.remote("local[2]")
for key, value in SESSION_SETTINGS.items():
    builder = builder.config(key, value)
spark = builder.getOrCreate()
assert type(spark).__module__.startswith("pyspark.sql.connect"), type(spark)

try:  # the guard is meaningful only if this session really refuses the RDD API
    _ = spark.range(1).rdd
    raise SystemExit("expected Spark Connect to refuse .rdd")
except Exception as error:  # noqa: BLE001
    assert "rdd" in str(error).lower() or "NOT_IMPLEMENTED" in str(error) or "JVM" in str(error), error

files = list_csv_files(spark, fixtures)
counts = {f.split("/")[-1]: read_vra_file(spark, f).count() for f in files}
with cached(transform_aerodromes(read_registry(spark, f"{fixtures}/aerodromes"))) as aerodromes:
    n_aerodromes = aerodromes.count()
print(f"RESULT {sorted(counts.items())} aerodromes={n_aerodromes}")
spark.stop()
