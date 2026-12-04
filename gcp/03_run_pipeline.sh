#!/usr/bin/env bash
# Run the pipeline on Dataproc Serverless (Spark without creating a cluster).
# You pay only for the job's run time.
set -euo pipefail
source "$(dirname "$0")/config.sh"

echo ">> Packaging the code (dist/flights.zip)"
mkdir -p dist && rm -f dist/flights.zip
(cd src && zip -rq ../dist/flights.zip flights -x '*__pycache__*')

echo ">> Submitting the batch job"
# --version=3.0 -> runtime with Spark 4.0, Java 17 and Python 3.12 (same versions as the Dockerfile)
# everything after "--" is passed as arguments to our main.py
gcloud dataproc batches submit pyspark jobs/run_pipeline.py \
  --project="$PROJECT_ID" \
  --region="$REGION" \
  --version=3.0 \
  --py-files=dist/flights.zip \
  --deps-bucket="gs://$BUCKET" \
  -- --base "gs://$BUCKET" --cluster
