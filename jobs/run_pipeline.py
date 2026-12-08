"""Entry point of the Databricks pipeline job (databricks.yml).

Databricks runs it as a Python script task from the files the bundle uploads. The package is not
pip-installed there: installing it would also install pyspark and delta-spark over the platform's own
versions. Putting `src/` on the import path is enough.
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
