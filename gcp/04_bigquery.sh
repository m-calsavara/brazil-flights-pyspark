#!/usr/bin/env bash
# Load the Gold tables (Parquet in the bucket) into BigQuery so you can query them
# with SQL or plug them into a dashboard (e.g. Looker Studio).
set -euo pipefail
source "$(dirname "$0")/config.sh"

bq --location="$REGION" mk --dataset "$PROJECT_ID:$DATASET" 2>/dev/null || echo "(dataset already exists)"

for table in airline_punctuality airport_punctuality delays_by_hour_weekday route_ranking anac_crosscheck; do
  echo ">> $table"
  bq load --replace --source_format=PARQUET \
    "$PROJECT_ID:$DATASET.$table" \
    "gs://$BUCKET/gold/$table/*.parquet"
done

echo "Try it in the BigQuery console:"
echo "  SELECT * FROM \`$PROJECT_ID.$DATASET.airline_punctuality\` ORDER BY scheduled_flights DESC LIMIT 10"
