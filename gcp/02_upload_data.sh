#!/usr/bin/env bash
# Upload the downloaded CSV files (flights and aerodrome registry) to the bucket.
set -euo pipefail
source "$(dirname "$0")/config.sh"

gcloud storage cp data/raw/vra/*.csv "gs://$BUCKET/raw/vra/"
gcloud storage cp data/raw/aerodromes/*.csv "gs://$BUCKET/raw/aerodromes/"
gcloud storage ls "gs://$BUCKET/raw/vra/" "gs://$BUCKET/raw/aerodromes/"
