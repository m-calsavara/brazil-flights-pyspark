"""Build the yearly summary (README "Results" and the project page) from the Silver layer.

Usage:
    python scripts/summarize_year.py --year 2025
    python scripts/summarize_year.py --year 2025 --base data --out docs/data/summary_2025.json

Run the pipeline first (python -m flights.main) so that Silver exists. In Docker, mount both the data
folder and docs/ (see docs/pages.md).
"""

import argparse
import json
from pathlib import Path

from flights.config import Paths
from flights.spark import create_spark
from flights.summary import summarize_year
from flights.tables import read_table


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--base", default="data", help="base folder of the pipeline data (default: data)")
    p.add_argument("--out", type=Path, help="output JSON (default: docs/data/summary_<year>.json)")
    args = p.parse_args()
    out = args.out or Path(f"docs/data/summary_{args.year}.json")

    spark = create_spark("summary")
    paths = Paths(args.base)
    summary = summarize_year(read_table(spark, paths.silver), read_table(spark, paths.silver_aerodromes), args.year)
    spark.stop()

    if summary["silver_rows"] == 0:
        raise SystemExit(f"No Silver rows for {args.year}: download that year and run the pipeline first")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[summary] {args.year}: {summary['silver_rows']:,} Silver rows -> {out}")


if __name__ == "__main__":
    main()
