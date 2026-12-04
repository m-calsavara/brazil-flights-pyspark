"""Entry point for Dataproc Serverless (GCP).

Dataproc receives this script plus the zipped `flights` package (--py-files) and forwards
the arguments that come after "--". See gcp/03_run_pipeline.sh.
"""

import sys

from flights.main import main

if __name__ == "__main__":
    main(sys.argv[1:])
