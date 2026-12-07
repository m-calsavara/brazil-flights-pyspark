"""Reference data: ANAC's registry of public aerodromes (Lista de Aeródromos Públicos V2).

One row per aerodrome with its official name, city, state and coordinates. Gold joins it to
the flights so airports can be shown by name and analyzed by state.

Things to watch out for in this file (different from the VRA files):
  - it is encoded in Latin-1 (ISO-8859-1), not UTF-8. `spark.read.text` ignores the encoding
    option and `spark.read.csv` infers the column count from the FIRST line, which here is the
    one-column "Atualizado em: ..." preamble. So the file is read as bytes and decoded explicitly;
  - the `UF` column holds the state's full name ("São Paulo") and is sometimes empty, while the
    `CIAD` code always starts with the state's two-letter code ("SP0002"). The state comes from CIAD;
  - decimals use a comma ("750,0");
  - it only lists PUBLIC aerodromes: private ones (farms, company airstrips) that appear in a few
    flights are not in it, so the join is a LEFT join and coverage is reported, never assumed.
"""

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from flights.bronze import list_csv_files
from flights.columns import normalize_columns
from flights.tables import read_table, write_table

ENCODING = "ISO-8859-1"


def read_registry(spark: SparkSession, folder: str) -> DataFrame:
    """Read every CSV in the folder as raw strings (normally a single file).

    binaryFile + decode gives control over the encoding. The whole file becomes one row, which is
    fine for a ~100 KB reference file (the big VRA files use the line-based reader in bronze.py)."""
    lines = (
        spark.read.format("binaryFile")
        .option("pathGlobFilter", "*.csv")
        .load(folder)
        .select(F.posexplode(F.split(F.decode("content", ENCODING), r"\r?\n")).alias("position", "value"))
        .orderBy("position")  # the header must stay the first line
        .filter(~F.lower(F.col("value")).startswith("atualizado") & (F.length(F.trim("value")) > 0))
    )
    df = spark.read.csv(lines.rdd.map(lambda row: row.value), sep=";", header=True, inferSchema=False)
    return normalize_columns(df)


def clean(column: str) -> Column:
    """Trimmed text, with blanks as real nulls (so coalesce can fall back to another column)."""
    value = F.trim(F.col(column))
    return F.when(value != "", value)


def to_double(column: str) -> Column:
    """'750,0' -> 750.0 ; anything unparseable -> null."""
    return F.regexp_replace(clean(column), ",", ".").try_cast("double")


def transform_aerodromes(raw: DataFrame) -> DataFrame:
    """Keep the useful columns with English names; one row per ICAO code."""
    icao = F.upper(clean("codigo_oaci"))
    return (
        raw.select(
            icao.alias("icao"),
            clean("nome").alias("airport_name"),
            # the city the airport serves ("Natal"), rather than where it physically is
            # ("São Gonçalo do Amarante"): it is how people know the airport
            F.coalesce(clean("municipio_servido"), F.initcap(clean("municipio"))).alias("city"),
            F.upper(F.substring(clean("ciad"), 1, 2)).alias("state"),
            to_double("latgeopoint").alias("latitude"),
            to_double("longeopoint").alias("longitude"),
            to_double("altitude").alias("altitude_m"),
        )
        .filter(icao.rlike("^[A-Z0-9]{4}$"))
        .dropDuplicates(["icao"])
    )


def run_aerodromes(spark: SparkSession, source: str, target: str) -> DataFrame:
    if not list_csv_files(spark, source):
        raise FileNotFoundError(
            f"No aerodrome registry in {source}. Run first: python scripts/download_data.py --aerodromes"
        )
    registry = transform_aerodromes(read_registry(spark, source))
    # small table: one file is enough. Delta keeps previous registry versions in its history.
    write_table(registry.coalesce(1), target, partition_by=None)
    result = read_table(spark, target)
    print(f"[aerodromes] {result.count():,} aerodromes written to {target}")
    return result


def coverage(flights: DataFrame, aerodromes: DataFrame) -> float:
    """% of flight endpoints (origins and destinations) found in the registry. Printed, not enforced."""
    origins = flights.select(F.col("origin").alias("icao"))
    destinations = flights.select(F.col("destination").alias("icao"))
    known = aerodromes.select("icao", F.lit(1).alias("_known"))
    row = (
        origins.unionAll(destinations)
        .join(F.broadcast(known), "icao", "left")
        .agg(F.count(F.lit(1)).alias("n"), F.count("_known").alias("found"))  # count(col) skips nulls
        .first()
    )
    pct = 100 * row.found / row.n if row.n else 0.0
    print(f"[aerodromes] {pct:.2f}% of flight endpoints are in the public aerodrome registry")
    return pct
