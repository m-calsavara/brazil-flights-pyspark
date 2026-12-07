"""Load the LOCAL Gold tables into BigQuery, without Cloud Storage or Dataproc.

Usage:
    python scripts/load_bigquery.py --project my-project-id
    python scripts/load_bigquery.py --project my-project-id --dataset brazil_flights --gold data/gold

Why this exists: the full GCP flow (gcp/*.sh) runs Spark on Dataproc, which needs billing.
The Gold tables are small (a few KB each), so they can be built locally and uploaded straight
from disk. This works in the BigQuery sandbox (free, no billing account; tables expire after 60 days).

Requires the Google Cloud CLI (`bq`) and `gcloud auth login`. Every table found under the Gold
folder is loaded, replacing the previous version, so new Gold tables need no change here.
"""

import argparse
import shutil
import subprocess
import sys
from pathlib import Path


def bq(*args: str) -> None:
    """Run a bq command, stopping on the first error."""
    executable = shutil.which("bq")  # finds bq.cmd on Windows too
    if executable is None:
        sys.exit("bq not found: install the Google Cloud CLI (https://cloud.google.com/sdk/docs/install)")
    subprocess.run([executable, *args], check=True)


def gold_tables(gold: Path) -> dict[str, Path]:
    """{table name: its single Parquet file}. Gold writes one file per table (coalesce(1))."""
    tables = {}
    for folder in sorted(p for p in gold.iterdir() if p.is_dir()):
        files = list(folder.glob("*.parquet"))
        if len(files) != 1:
            sys.exit(f"Expected exactly 1 Parquet file in {folder}, found {len(files)}")
        tables[folder.name] = files[0]
    return tables


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--project", required=True, help="GCP project ID")
    p.add_argument("--dataset", default="brazil_flights")
    p.add_argument("--location", default="southamerica-east1")
    p.add_argument("--gold", type=Path, default=Path("data/gold"))
    args = p.parse_args()

    tables = gold_tables(args.gold)
    if not tables:
        sys.exit(f"No Gold tables in {args.gold}. Run the pipeline first: python -m flights.main")

    for name, file in tables.items():
        print(f">> {name}")
        bq(
            f"--project_id={args.project}",
            f"--location={args.location}",
            "load",
            "--replace",
            "--source_format=PARQUET",
            f"{args.dataset}.{name}",
            str(file),
        )

    print(f"\nDone: {len(tables)} table(s) in {args.project}:{args.dataset}. Try in the BigQuery console:")
    print(f"  SELECT * FROM `{args.project}.{args.dataset}.airline_punctuality` ORDER BY scheduled_flights DESC")


if __name__ == "__main__":
    main()
