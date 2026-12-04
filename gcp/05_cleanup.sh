#!/usr/bin/env bash
# Delete the bucket and the dataset so nothing keeps generating costs.
set -euo pipefail
source "$(dirname "$0")/config.sh"

read -r -p "This DELETES gs://$BUCKET and the $DATASET dataset. Type 'yes' to confirm: " ok
[[ "$ok" == "yes" ]] || { echo "Cancelled."; exit 0; }

gcloud storage rm -r "gs://$BUCKET"
bq rm -r -f "$PROJECT_ID:$DATASET"
echo "Resources removed."
