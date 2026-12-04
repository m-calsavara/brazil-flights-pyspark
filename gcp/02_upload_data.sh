#!/usr/bin/env bash
# Upload the downloaded CSV files (data/raw/vra) to the bucket.
set -euo pipefail
source "$(dirname "$0")/config.sh"

gcloud storage cp data/raw/vra/*.csv "gs://$BUCKET/raw/vra/"
gcloud storage ls "gs://$BUCKET/raw/vra/"
