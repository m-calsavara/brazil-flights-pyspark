#!/usr/bin/env bash
# Prepare the GCP project: enable APIs, create the bucket and open up networking
# for Dataproc Serverless. Run once.
set -euo pipefail
source "$(dirname "$0")/config.sh"

gcloud config set project "$PROJECT_ID"

echo ">> Enabling APIs"
gcloud services enable \
  dataproc.googleapis.com \
  dataproc-rm.googleapis.com \
  storage.googleapis.com \
  bigquery.googleapis.com

echo ">> Creating bucket gs://$BUCKET"
gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access || \
  echo "   (bucket already exists, moving on)"

# Dataproc Serverless runs without public IPs, so the subnet needs
# "Private Google Access" to read from and write to Cloud Storage.
echo ">> Enabling Private Google Access on the default subnet"
gcloud compute networks subnets update default \
  --region="$REGION" \
  --enable-private-ip-google-access

echo "Done!"
