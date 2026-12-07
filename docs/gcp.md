# Running on Google Cloud

The pipeline runs on **Dataproc Serverless**: you submit the code and Google spins up Spark,
runs the job and shuts everything down. Data lives in **Cloud Storage** and the Gold tables go to
**BigQuery**.

```
Cloud Storage (gs://bucket/raw)  ->  Dataproc Serverless (Spark 4)  ->  gs://bucket/{bronze,silver,gold}  ->  BigQuery
```

## Shortcut: BigQuery only (free sandbox, no billing)

Dataproc needs a billing account. If you only want the Gold tables in BigQuery, run the pipeline
**locally** and upload the result straight from disk (no bucket, no Dataproc). This works in the
[BigQuery sandbox](https://cloud.google.com/bigquery/docs/sandbox): free, no credit card, but tables
**expire after 60 days** (just run the script again).

```bash
gcloud auth login
gcloud projects create <your-project-id>          # or reuse an existing project
gcloud services enable bigquery.googleapis.com --project=<your-project-id>
bq --location=southamerica-east1 mk --dataset <your-project-id>:brazil_flights

python -m flights.main                             # or the Docker run: builds data/gold
python scripts/load_bigquery.py --project <your-project-id>
```

The script loads every table under `data/gold/` with `--replace`, so it is safe to rerun.

## ⚠️ Before you start: costs

GCP services are billed by usage. For a project this size the cost tends to be low, but
**set up a budget alert** under *Billing → Budgets & alerts* before running anything, and run
`05_cleanup.sh` when you're done. Check current Dataproc Serverless, Cloud Storage and BigQuery
prices on the Google Cloud pricing pages.

Tip: develop and test **locally** first (it's free). Use GCP only for the "official" run.

## Step by step

### 0. Install and authenticate gcloud

Install the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (it ships with `bq`) and run:

```bash
gcloud auth login
gcloud projects list        # note your project ID
```

### 1. Configure

Edit `gcp/config.sh` with your project ID. The default region is `southamerica-east1` (São Paulo).

### 2. Set up the project (once)

```bash
bash gcp/01_setup.sh
```

Enables the APIs, creates the bucket and turns on *Private Google Access* on the `default` subnet
(required because Dataproc Serverless runs without public IPs).

### 3. Upload the data

```bash
make data YEAR=2025          # if you haven't downloaded it yet
bash gcp/02_upload_data.sh
```

### 4. Run the pipeline

```bash
bash gcp/03_run_pipeline.sh
```

Follow it under *Console → Dataproc → Serverless → Batches*. The logs show the same
`[bronze]`, `[silver]`, `[quality]` and `[gold]` messages as a local run.

Extra arguments are passed to the pipeline, e.g. `bash gcp/03_run_pipeline.sh --months 2025-12` for an
incremental run.

**Delta Lake on Dataproc.** Locally, `delta-spark` downloads its jars from Maven when the session starts.
Dataproc Serverless workers have no internet access (only Private Google Access), so the script does it ahead
of time: it downloads `delta-spark_2.13` and `delta-storage` (version pinned in the script, same as
`pyproject.toml`) and uploads them to `gs://BUCKET/jars/`, passed with `--jars`; the Delta settings go in
`--properties`; the `delta` Python package is shipped inside `flights.zip` next to the code (`make package`).
*Not verified yet*: this path needs a billing account. The zip was checked to import `delta` and `flights`
in the Docker image, and the Maven URLs resolve.

### 5. Load into BigQuery

```bash
bash gcp/04_bigquery.sh
```

Now you can query the `brazil_flights` dataset with SQL.

### 6. Clean up

```bash
bash gcp/05_cleanup.sh
```

## Common problems

| Error | What to do |
|---|---|
| `Subnetwork ... does not support Private Google Access` | Run `01_setup.sh` again or enable it in the console under *VPC network → Subnets → default*. |
| `Permission denied` / `403` | Your account needs permissions on the project (Editor or Owner works on a personal project). |
| `Bucket name already taken` | Bucket names are global. Change `BUCKET` in `config.sh`. |
| `No CSV files found in gs://...` | Check that step 3 uploaded the files to `gs://BUCKET/raw/vra/`. |
| `ClassNotFoundException: ...DeltaSparkSessionExtension` | The Delta jars are missing: check `gs://BUCKET/jars/` and the `--jars` flag. |

## Why Dataproc Serverless?

- No cluster to create, size or remember to shut down.
- You pay only for run time.
- Runs Spark 4.0 + Python 3.12 + Java 17, the same versions as the `Dockerfile`, so what passes
  locally runs the same way in the cloud.
