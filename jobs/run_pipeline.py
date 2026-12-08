"""Entry point for cloud runs: Dataproc Serverless (GCP) and Databricks jobs.

- Dataproc receives this script plus the zipped `flights` package (--py-files) and forwards the
  arguments that come after "--". See gcp/03_run_pipeline.sh.
- Databricks runs it as a Python script task from the files the bundle uploads (databricks.yml).
  The package is not pip-installed there: installing it would also install pyspark and delta-spark
  over the runtime's own versions. Putting `src/` on the import path is enough.
"""

import sys
from pathlib import Path

try:
    SRC = Path(__file__).resolve().parents[1] / "src"
except NameError:  # some notebook-like runners don't define __file__
    SRC = Path.cwd().parent / "src"
if SRC.is_dir():
    sys.path.insert(0, str(SRC))

from flights.main import main  # noqa: E402 - needs the path set above

if __name__ == "__main__":
    main(sys.argv[1:])
