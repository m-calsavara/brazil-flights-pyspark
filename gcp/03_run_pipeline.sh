#!/usr/bin/env bash
# Run the pipeline on Dataproc Serverless (Spark without creating a cluster).
# You pay only for the job's run time.
set -euo pipefail
source "$(dirname "$0")/config.sh"

# Delta Lake on Dataproc (NOT verified yet: this project has only run Dataproc-free so far).
# Dataproc Serverless has no internet access, so Spark can't fetch Delta from Maven as it does locally:
#   - the Delta jars are downloaded here and passed with --jars;
#   - the Python package `delta` (pure Python) is shipped inside the code zip.
# Keep DELTA_VERSION equal to delta-spark in pyproject.toml.
DELTA_VERSION="4.0.1"
MAVEN="https://repo1.maven.org/maven2/io/delta"
JARS=("delta-spark_2.13-$DELTA_VERSION.jar" "delta-storage-$DELTA_VERSION.jar")

echo ">> Delta Lake jars -> gs://$BUCKET/jars/"
mkdir -p dist/jars
curl -sSfo "dist/jars/${JARS[0]}" "$MAVEN/delta-spark_2.13/$DELTA_VERSION/${JARS[0]}"
curl -sSfo "dist/jars/${JARS[1]}" "$MAVEN/delta-storage/$DELTA_VERSION/${JARS[1]}"
gcloud storage cp dist/jars/*.jar "gs://$BUCKET/jars/"

echo ">> Packaging the code (dist/flights.zip, with the delta Python package)"
rm -rf dist/py && mkdir -p dist/py && rm -f dist/flights.zip
pip install --quiet --no-deps --target dist/py "delta-spark==$DELTA_VERSION"
cp -r src/flights dist/py/
(cd dist/py && zip -rq ../flights.zip flights delta -x '*__pycache__*')

echo ">> Submitting the batch job"
# --version=3.0 -> runtime with Spark 4.0, Java 17 and Python 3.12 (same versions as the Dockerfile)
# everything after "--" is passed as arguments to our main.py (e.g. add --months 2025-12)
gcloud dataproc batches submit pyspark jobs/run_pipeline.py \
  --project="$PROJECT_ID" \
  --region="$REGION" \
  --version=3.0 \
  --py-files=dist/flights.zip \
  --jars="gs://$BUCKET/jars/${JARS[0]},gs://$BUCKET/jars/${JARS[1]}" \
  --properties="spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension,spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  --deps-bucket="gs://$BUCKET" \
  -- --base "gs://$BUCKET" --cluster "$@"
