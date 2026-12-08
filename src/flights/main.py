"""Pipeline entry point.

Examples:
    python -m flights.main                              # every layer, data in ./data (full refresh)
    python -m flights.main --months 2025-11,2025-12     # incremental: only those months change
    python -m flights.main --layer silver               # a single layer
    python -m flights.main --base gs://my-bucket --cluster   # on GCP (Dataproc)
    python -m flights.main --base /Volumes/workspace/brazil_flights/files --tables workspace.brazil_flights
                                                        # on Databricks (see docs/databricks.md)
"""

import argparse
import time

from flights.aerodromes import run_aerodromes
from flights.bronze import run_bronze
from flights.config import Paths
from flights.gold import run_gold
from flights.quality import check_quality
from flights.silver import run_silver
from flights.spark import create_spark, on_databricks

LAYERS = ["bronze", "silver", "gold"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="ANAC scheduled flights (VRA) pipeline")
    p.add_argument("--base", default="data", help="local folder, gs://bucket or /Volumes/... (default: data)")
    p.add_argument(
        "--tables",
        help="catalog.schema: write Unity Catalog tables there instead of folders under --base (Databricks)",
    )
    p.add_argument("--layer", choices=[*LAYERS, "all"], default="all")
    p.add_argument("--cluster", action="store_true", help="don't force local Spark (use on Dataproc)")
    p.add_argument(
        "--months",
        type=lambda text: [m.strip() for m in text.split(",") if m.strip()],
        help="incremental run for these months only, e.g. 2025-11,2025-12 (default: full refresh)",
    )
    args = p.parse_args(argv)
    # an empty value (e.g. a blank job parameter) means "no months": full refresh
    args.months = args.months or None
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    paths = Paths(args.base, args.tables)
    spark = create_spark(local=not args.cluster)
    layers = LAYERS if args.layer == "all" else [args.layer]

    start = time.time()
    if "bronze" in layers:
        run_bronze(spark, paths.raw, paths.bronze, args.months)
    if "silver" in layers:
        silver = run_silver(spark, paths.bronze, paths.silver, args.months)
        check_quality(silver)
        run_aerodromes(spark, paths.raw_aerodromes, paths.silver_aerodromes)
    if "gold" in layers:
        run_gold(spark, paths.silver, paths.silver_aerodromes, paths.gold)
    print(f"Pipeline finished in {time.time() - start:.0f}s")
    if not on_databricks():  # on Databricks the platform owns the session
        spark.stop()


if __name__ == "__main__":
    main()
