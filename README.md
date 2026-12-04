# ✈️ Brazil Flights: a PySpark data pipeline

A data pipeline that processes **every scheduled flight in Brazil** from ANAC's open data
(the VRA dataset, *Voo Regular Ativo*) to answer one question: **which airlines, airports, routes
and times of day have the most delays and cancellations?**

The project follows the **medallion architecture** (Bronze → Silver → Gold) and runs **locally with
Docker** or **in the cloud on Google Cloud** (Dataproc Serverless + Cloud Storage + BigQuery) with
the same code.

![CI](https://github.com/YOUR-USERNAME/brazil-flights-pyspark/actions/workflows/ci.yml/badge.svg)

---

## Questions this project answers

| Question | Gold table |
|---|---|
| Which airlines are most punctual, and which cancel the most? | `airline_punctuality` |
| Which departure airports concentrate the most delays? | `airport_punctuality` |
| At what hour and weekday do delays concentrate? | `delays_by_hour_weekday` |
| Which routes are the most problematic each month? | `route_ranking` |

## Architecture

```mermaid
flowchart LR
    A[ANAC<br/>monthly VRA CSVs] -->|download_data.py| B[(raw/<br/>CSV)]
    B -->|bronze.py| C[(Bronze<br/>Parquet, raw strings)]
    C -->|silver.py + quality.py| D[(Silver<br/>clean and typed)]
    D -->|gold.py| E[(Gold<br/>4 aggregated tables)]
    E -->|bq load| F[BigQuery / Looker Studio]

    subgraph "Local (Docker) or GCP (Dataproc Serverless + GCS)"
        B
        C
        D
        E
    end
```

| Layer | What it does |
|---|---|
| **Bronze** | Reads the CSVs, skips the extra line above the header, strips the BOM, standardizes column names and writes Parquet partitioned by month. No values are changed. |
| **Silver** | Unifies column names that changed over the years, parses timestamps in several formats, turns `null`/`N/A` into real nulls, drops duplicates and invalid rows, computes delays and time dimensions. Runs **data quality checks**. |
| **Gold** | Aggregates punctuality metrics (% delayed, % cancelled, mean and median delay) by airline, airport, hour and route, with a monthly ranking built with *window functions*. |

## Stack

- **PySpark 4.0** (DataFrame API, window functions, partitioning)
- **Parquet** as the storage format
- **pytest** for unit and end-to-end tests (30 tests)
- **Docker** for a reproducible environment
- **GitHub Actions** for CI (lint + tests on every push)
- **Google Cloud**: Cloud Storage, Dataproc Serverless and BigQuery

## How to run

### Option 1: Docker (recommended)

```bash
make data YEAR=2025 MONTHS=1-12   # downloads the ANAC CSVs into data/raw/vra/
make docker-pipeline              # runs Bronze -> Silver -> Gold
make docker-test                  # runs the tests
```

### Option 2: local Python

Requirements: Python 3.11+ and Java 17 or 21.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
make data YEAR=2025
make pipeline
make test
```

Results land in `data/gold/`. To explore them:

```python
from flights.spark import create_spark
spark = create_spark()
spark.read.parquet("data/gold/airline_punctuality").show()
```

### Option 3: Google Cloud

Step-by-step guide in [`docs/gcp.md`](docs/gcp.md). In short:

```bash
# edit gcp/config.sh with your project ID
bash gcp/01_setup.sh          # APIs, bucket, networking (once)
bash gcp/02_upload_data.sh    # CSVs -> Cloud Storage
bash gcp/03_run_pipeline.sh   # pipeline on Dataproc Serverless
bash gcp/04_bigquery.sh       # Gold tables -> BigQuery
bash gcp/05_cleanup.sh        # delete everything when you're done
```

## Project structure

```
├── src/flights/
│   ├── config.py       # paths (local or gs://) and parameters
│   ├── spark.py        # SparkSession factory
│   ├── columns.py      # column name standardization
│   ├── bronze.py       # CSV ingestion
│   ├── silver.py       # cleaning and transformation
│   ├── quality.py      # data quality rules
│   ├── gold.py         # analytical tables
│   └── main.py         # entry point (CLI)
├── jobs/run_pipeline.py     # Dataproc entry point
├── scripts/download_data.py # ANAC data download
├── gcp/                     # Google Cloud deployment scripts
├── tests/                   # tests + fictional test data
├── Dockerfile, Makefile, pyproject.toml
└── .github/workflows/ci.yml
```

## Design decisions and data quirks

The ANAC files are not "just read and go". The pipeline handles:

- **An extra line on top**: line 1 is `Atualizado em: ...` (last updated); the real header is on line 2.
- **A UTF-8 BOM** glued to the first column name.
- **Column names that differ across years** (e.g. `Sigla ICAO Aeroporto Origem` vs `ICAO Aeródromo Origem`).
  When years are combined both versions coexist; Silver merges them with `coalesce`.
- **Different timestamp formats**: `dd/MM/yyyy HH:mm` in older files and ISO with up to 9 fractional digits
  in newer ones. Each format is tried **explicitly**: letting a library "guess" can swap day and month.
- **The reference month comes from the file name**, not the flight date, because flights around midnight
  at month end appear in the previous month's file.
- **Correct denominators**: % cancelled uses *scheduled* flights; % delayed uses *completed* flights.
- **Delayed = departure more than 15 min after schedule** (the international on-time standard).
- **Gold scope**: domestic passenger flights only (line type `N`); cargo flights are excluded.
- **Idempotency**: reprocessing a month replaces only that month's partition (`partitionOverwriteMode=dynamic`).
- **Source values stay in Portuguese** (e.g. flight status `REALIZADO`/`CANCELADO`); all code and output
  column names are in English.

## Results

> ✍️ *Fill in this section after running the pipeline on real data: 3 to 5 findings with numbers,
> plus a chart or a link to a Looker Studio dashboard if possible. This is the part recruiters read most.*

- ...

## Next steps

- [ ] Replace Parquet with **Delta Lake** (time travel, `MERGE` for incremental loads)
- [ ] Orchestrate with **Airflow** (or Cloud Composer) to run monthly
- [ ] Enrich with ANAC's aerodrome registry (city and state for each airport)
- [ ] Public **Looker Studio** dashboard on top of BigQuery

## Data source

[ANAC: Open Data](https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos), VRA dataset (Voo Regular Ativo).
The files in `tests/fixtures/` are **fictional**, created only for testing.
