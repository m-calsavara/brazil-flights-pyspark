"""Build the yearly summary (README "Results" and the project page) from the Silver layer.

Usage:
    python scripts/summarize_year.py --year 2025
    python scripts/summarize_year.py --year 2025 --base data --out docs/data/summary_2025.json

On Databricks it is the `summary` task of the pipeline job (databricks.yml), reading the Unity Catalog
tables and writing the JSON to the volume; copy it into the repository with
    databricks fs cp --overwrite dbfs:/Volumes/workspace/brazil_flights/files/summary/summary_2025.json docs/data/
(see docs/pages.md).

Locally, run the pipeline first (python -m flights.main) so that Silver exists. In Docker, mount both
the data folder and docs/.
"""

import argparse
import json
import sys
from pathlib import Path

try:
    SRC = Path(__file__).resolve().parents[1] / "src"
except NameError:  # some notebook-like runners don't define __file__
    SRC = Path.cwd().parent / "src"
if SRC.is_dir():  # Databricks: the package is not pip-installed (see jobs/run_pipeline.py)
    sys.path.insert(0, str(SRC))

from flights.config import Paths  # noqa: E402 - needs the path set above
from flights.spark import create_spark, on_databricks  # noqa: E402
from flights.summary import summarize_year  # noqa: E402
from flights.tables import read_table  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--base", default="data", help="base folder of the pipeline data (default: data)")
    p.add_argument("--tables", help="catalog.schema: read Unity Catalog tables instead of folders (Databricks)")
    p.add_argument("--out", type=Path, help="output JSON (default: docs/data/summary_<year>.json)")
    args = p.parse_args(argv)
    out = args.out or Path(f"docs/data/summary_{args.year}.json")

    spark = create_spark("summary")
    paths = Paths(args.base, args.tables)
    summary = summarize_year(read_table(spark, paths.silver), read_table(spark, paths.silver_aerodromes), args.year)
    if not on_databricks():
        spark.stop()

    if summary["silver_rows"] == 0:
        raise SystemExit(f"No Silver rows for {args.year}: download that year and run the pipeline first")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[summary] {args.year}: {summary['silver_rows']:,} Silver rows -> {out}")


if __name__ == "__main__":
    main(sys.argv[1:])
