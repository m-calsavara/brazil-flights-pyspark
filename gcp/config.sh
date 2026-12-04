# GCP configuration. Fill in YOUR values before running the other scripts.
# (Nothing secret here: a project ID and a bucket name are not passwords.)

export PROJECT_ID="your-project-id"           # gcloud projects list
export REGION="southamerica-east1"            # São Paulo
export BUCKET="${PROJECT_ID}-brazil-flights"  # bucket names are global: must be unique
export DATASET="brazil_flights"               # BigQuery dataset for the Gold tables
