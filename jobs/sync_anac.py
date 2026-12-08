"""Databricks task: bring the raw files in the volume up to date with the ANAC website.

First task of the scheduled job `brazil-flights-monthly-refresh` (databricks.yml). It downloads only new or
changed monthly files (see scripts/download_data.py: sync) plus the aerodrome registry, and hands the
changed months to the next tasks as *task values*:
  - changed = "true" / "false"  -> the condition task decides whether the pipeline runs at all;
  - months  = "2026-09,2026-10" -> passed to the pipeline job as its `months` parameter (incremental MERGE).

With --commit (last task of the job, after the pipeline succeeded) it only confirms the pending manifest:
until then a failed pipeline run means the same months are reported again next time.

Plain Python (no Spark): volume paths (/Volumes/...) are ordinary folders for Python on Databricks.
"""

import argparse
import sys
from pathlib import Path

try:
    ROOT = Path(__file__).resolve().parents[1]
except NameError:  # some notebook-like runners don't define __file__
    ROOT = Path.cwd().parent
sys.path.insert(0, str(ROOT / "scripts"))

from download_data import commit_pending_manifest, download_aerodromes, sync, sync_years  # noqa: E402


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Sync the ANAC raw files into a folder or volume")
    p.add_argument("--root", type=Path, required=True, help="e.g. /Volumes/workspace/brazil_flights/files")
    p.add_argument("--commit", action="store_true", help="confirm the pending manifest (after the pipeline)")
    args = p.parse_args(argv)
    if args.commit:
        commit_pending_manifest(args.root)
        return

    changed = sync(args.root, sync_years(), defer_manifest=True)
    download_aerodromes(args.root)  # small snapshot: refreshed every run, used at the next pipeline run

    from databricks.sdk.runtime import dbutils  # only exists on Databricks

    dbutils.jobs.taskValues.set(key="changed", value="true" if changed else "false")
    dbutils.jobs.taskValues.set(key="months", value=",".join(changed))


if __name__ == "__main__":
    main(sys.argv[1:])
