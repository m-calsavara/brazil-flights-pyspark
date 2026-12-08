# Reproducible environment for local runs and tests: Python 3.12 + Java 17 + Spark 4
# (Spark 4 and Python 3.12 are also what Databricks serverless environment 4 runs)
FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps make \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml README.md ./

# Dependencies first, read from pyproject.toml (single source of versions). This layer and the next
# only rebuild when pyproject.toml changes, not on every code change.
RUN python -c "import tomllib, subprocess, sys; p = tomllib.load(open('pyproject.toml', 'rb'))['project']; subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--no-cache-dir', *p['dependencies'], *p['optional-dependencies']['dev']])"

# Download the Delta Lake jars now (Spark fetches them from Maven on the first Delta session),
# so running the container needs no internet access
RUN python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; configure_spark_with_delta_pip(SparkSession.builder.master('local[1]')).getOrCreate().stop()"

COPY src ./src
RUN pip install --no-cache-dir --no-deps -e .

COPY . .

# Default: run the full pipeline on ./data (mount the folder with -v)
CMD ["python", "-m", "flights.main"]
