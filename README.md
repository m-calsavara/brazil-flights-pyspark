# ✈️ Brazil Flights: a PySpark data pipeline

A data pipeline that processes **every scheduled flight in Brazil** from ANAC's open data
(the VRA dataset, *Voo Regular Ativo*) to answer one question: **which airlines, airports, routes
and times of day have the most delays and cancellations?**

The project follows the **medallion architecture** (Bronze → Silver → Gold) and runs with the same code
**locally with Docker**, on **Databricks** (serverless, Unity Catalog, deployed as an Asset Bundle) or on
**Google Cloud** (Dataproc Serverless + Cloud Storage + BigQuery).

![CI](https://github.com/m-calsavara/brazil-flights-pyspark/actions/workflows/ci.yml/badge.svg)

📊 **[See the 2025 results with charts](https://m-calsavara.github.io/brazil-flights-pyspark/)**

---

## Questions this project answers

| Question | Gold table |
|---|---|
| Which airlines are most punctual, and which cancel the most? | `airline_punctuality` |
| Which departure airports concentrate the most delays? | `airport_punctuality` |
| At what hour and weekday do delays concentrate? | `delays_by_hour_weekday` |
| Which routes are the most problematic each month? | `route_ranking` |
| Which states have the most delays? | `state_punctuality` |
| Does the delay calculation agree with ANAC's own categories? (validation) | `anac_crosscheck` |

## Architecture

```mermaid
flowchart LR
    A[ANAC<br/>monthly VRA CSVs] -->|download_data.py| B[(raw/<br/>CSV)]
    R[ANAC<br/>aerodrome registry] -->|download_data.py --aerodromes| B
    B -->|bronze.py| C[(Bronze<br/>Delta, raw strings)]
    C -->|silver.py + quality.py<br/>MERGE| D[(Silver<br/>Delta, clean and typed)]
    B -->|aerodromes.py| D2[(Silver<br/>Delta, aerodromes)]
    D -->|gold.py| E[(Gold<br/>Parquet, 6 tables)]
    D2 -->|join: name, city, state| E
    E -->|bq load| F[BigQuery]
    D -->|summarize_year.py| G[Project page<br/>GitHub Pages]

    subgraph "Local (Docker), Databricks (serverless + Unity Catalog) or GCP (Dataproc + GCS)"
        B
        C
        D
        D2
        E
    end
```

| Layer | What it does |
|---|---|
| **Bronze** | Reads the CSVs, skips the extra line above the header, strips the BOM, standardizes column names and writes a **Delta** table partitioned by month. No values are changed. |
| **Silver** | Unifies column names that changed over the years, parses timestamps in several formats, turns `null`/`N/A` into real nulls, drops duplicates and invalid rows, computes delays and time dimensions. Runs **data quality checks**. Stored as **Delta**; a monthly reload is a `MERGE`. |
| **Silver (aerodromes)** | Reads ANAC's public aerodrome registry (Latin-1 encoded), keeps one row per ICAO code with name, city, state and coordinates. Reference data: a dimension for Gold. |
| **Gold** | Aggregates punctuality metrics (% delayed, % cancelled, mean and median delay) by airline, airport, state, hour and route, with a monthly ranking built with *window functions*. Airports get their name, city and state from the registry (broadcast join). |

## Stack

- **PySpark 4.0** (DataFrame API, window functions, partitioning)
- **Delta Lake 4.0** for Bronze and Silver (ACID writes, `MERGE`, time travel); plain **Parquet** for Gold
- **pytest** for unit and end-to-end tests (76 tests, including a Spark Connect compatibility check)
- **Docker** for a reproducible environment
- **GitHub Actions** for CI (lint + tests on every push)
- **Databricks**: serverless jobs, Unity Catalog tables and volumes, Asset Bundles (infrastructure as code)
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

#### Incremental runs and time travel (Delta Lake)

Without `--months` the pipeline does a **full refresh** (rewrites Bronze and Silver). With `--months` it
reprocesses only those months, like a dbt incremental model:

```bash
python -m flights.main --months 2025-12          # or 2025-11,2025-12
```

Bronze replaces just those partitions (`replaceWhere`); Silver applies a `MERGE` and prints how many rows were
inserted, updated and deleted. Re-running a month that did not change prints `0 / 0 / 0`. Every write is a new
table version, so earlier states stay readable:

```python
from delta.tables import DeltaTable
DeltaTable.forPath(spark, "data/silver/flights").history().select("version", "operation", "operationMetrics").show(truncate=False)
spark.read.format("delta").option("versionAsOf", 0).load("data/silver/flights")   # the table before the MERGE
```

### Option 3: Databricks (Free Edition, no credit card)

Step-by-step guide in [`docs/databricks.md`](docs/databricks.md). The job, the schema and the volume are
defined in [`databricks.yml`](databricks.yml). Here the layers are Unity Catalog tables
(`workspace.brazil_flights.silver_flights`...) instead of folders. In short:

```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com
databricks bundle deploy                                   # schema, volume, job, code
databricks fs cp -r data/raw/vra dbfs:/Volumes/workspace/brazil_flights/files/raw/vra   # + raw/aerodromes
databricks bundle run pipeline                             # or: --params months=2025-12
```

Verified with the full 2025 data: same row counts and same Gold values as the local run.

### Option 4: Google Cloud

Step-by-step guide in [`docs/gcp.md`](docs/gcp.md). In short:

```bash
# edit gcp/config.sh with your project ID
bash gcp/01_setup.sh          # APIs, bucket, networking (once)
bash gcp/02_upload_data.sh    # CSVs -> Cloud Storage
bash gcp/03_run_pipeline.sh   # pipeline on Dataproc Serverless
bash gcp/04_bigquery.sh       # Gold tables -> BigQuery
bash gcp/05_cleanup.sh        # delete everything when you're done
```

**No billing account?** Run the pipeline locally and upload only the Gold tables to the free BigQuery sandbox:
`python scripts/load_bigquery.py --project <your-project-id>` (details in [`docs/gcp.md`](docs/gcp.md)).

## Project structure

```
├── src/flights/
│   ├── config.py       # paths (local, gs://, Databricks volume or catalog tables) and parameters
│   ├── spark.py        # SparkSession factory (Delta Lake enabled), platform helpers
│   ├── tables.py       # Delta read/write helpers (paths or catalog tables; full refresh or month replace)
│   ├── columns.py      # column name standardization
│   ├── bronze.py       # CSV ingestion
│   ├── silver.py       # cleaning and transformation
│   ├── quality.py      # data quality rules
│   ├── aerodromes.py   # aerodrome registry (reference data)
│   ├── gold.py         # analytical tables
│   ├── summary.py      # yearly summary (README results and project page)
│   └── main.py         # entry point (CLI)
├── jobs/run_pipeline.py     # entry point for Dataproc and Databricks jobs
├── databricks.yml           # Databricks Asset Bundle: schema, volume and job
├── scripts/download_data.py # ANAC data download
├── scripts/load_bigquery.py # local Gold tables -> BigQuery (sandbox-friendly)
├── scripts/summarize_year.py # yearly summary -> docs/data/summary_<year>.json
├── docs/index.html          # project page with the charts (GitHub Pages)
├── docs/databricks.md       # Databricks guide (what changed for serverless)
├── gcp/                     # Google Cloud deployment scripts
├── tests/                   # tests + fictional test data
├── Dockerfile, Makefile, pyproject.toml
└── .github/workflows/ci.yml
```

## Design decisions and data quirks

The ANAC files are not "just read and go". The pipeline handles:

- **Files are not all alike**: some files start with an `Atualizado em: ...` (last updated) line and a UTF-8 BOM
  glued to the first column name; the 2025 files have neither (header on line 1). Bronze filters that line
  and strips the BOM only when present, so both layouts work.
- **Look-alike columns**: the 2025 files have both `Sigla ICAO Empresa Aérea` (the code, e.g. `AZU`) and
  `Empresa Aérea` (the airline's name). Only the code is mapped to `airline`; a test guards against mixing them.
- **Column names that differ across years** (e.g. `Sigla ICAO Aeroporto Origem` vs `ICAO Aeródromo Origem`).
  When years are combined both versions coexist; Silver merges them with `coalesce`.
- **Different timestamp formats**: `dd/MM/yyyy HH:mm` in older files and ISO with up to 9 fractional digits
  in newer ones. Each format is tried **explicitly**: letting a library "guess" can swap day and month.
- **The reference month comes from the file name**, not the flight date, because flights around midnight
  at month end appear in the previous month's file.
- **Correct denominators**: % cancelled uses *scheduled* flights; % delayed uses *completed* flights.
- **Delayed = departure more than 15 min after schedule** (the international on-time standard).
  ANAC's own categories (`Situação Partida`) treat up to **30 min** as on time, so our delay rates are
  stricter than ANAC's. ANAC publishes the category names but not their limits: the 30-min cut-off was
  inferred from the data (and is confirmed by the 99.97% agreement below).
- **Flights without a schedule are kept**: about 2.7% of completed flights (Jan-Mar 2025) have no scheduled
  time. They are all non-regular operations (`Código DI` other than `0`). ANAC does not publish what each
  DI code means; the data suggests, for example, that DI `3` marks returns to the origin airport (every such
  row has origin = destination, median duration 25 min). They are real flights, so Silver keeps them (flag `has_schedule`); Gold leaves them out of
  punctuality metrics, because a flight with no schedule cannot be on time or late.
- **Cross-check against the source**: the files also carry ANAC's own delay category (`Situação Partida`).
  The `anac_crosscheck` Gold table rebuilds that category from our delay calculation and measures agreement:
  99.7% to 100% per category in Jan-Mar 2025, with mismatches only at the exact boundaries (31, 61, 121 min).
- **The aerodrome registry has its own quirks**: it is Latin-1 encoded (not UTF-8), its `UF` column holds the
  state's full name and is sometimes empty, so the two-letter state comes from the `CIAD` code (`SP0002`), and
  it only lists *public* aerodromes: 99.82% of departures in scope match it; the rest are private airstrips,
  kept with an empty state (LEFT join, coverage printed on every run). The city is the one the airport
  *serves* (SBSG serves Natal, though it sits in São Gonçalo do Amarante).
- **Gold scope**: domestic passenger flights only (line type `N`); cargo flights are excluded.
- **Delta Lake for Bronze and Silver, Parquet for Gold**: ANAC republishes months (late corrections), so
  reloading one month must not rewrite the whole year. Bronze replaces only the months given (`replaceWhere`);
  Silver uses `MERGE` on the flight key (airline, flight number, origin, destination, departure) and updates a
  row only when its content changed (`record_hash`, a SHA-256 of the row), so an unchanged month causes no
  writes. Rows that disappeared from a republished month are deleted (`whenNotMatchedBySourceDelete`, limited
  to the months processed). Gold stays plain Parquet: it is rebuilt from Silver on every run, and BigQuery
  loads `*.parquet` files directly; a Delta folder keeps old files until `VACUUM`, which `bq load` would count twice.
  On Databricks, Gold is a managed Delta table instead: there is no `bq load` there, and the tables are
  queried with SQL in the workspace.
- **One code base, three platforms**: Databricks serverless runs Spark through Spark Connect, which has no
  RDD API, no access to the JVM, no `cache()` and a fixed timestamp type. The code uses none of them
  (`from_csv` instead of `spark.read.csv(rdd)`, the `binaryFile` source to list files, optional caching,
  an explicit cast to `TIMESTAMP_NTZ`), and a test runs the file readers over a local Spark Connect session.
- **Wall-clock times, no time zone**: ANAC publishes local times. They are stored as `TIMESTAMP_NTZ`, so
  they never shift when collected to Python or loaded into BigQuery, and are parsed with the session in
  UTC, which has no daylight-saving gaps (Brazil had DST until 2019).
- **Idempotency**: running the same months again gives the same tables (`MERGE` reports 0 inserted, 0 updated,
  0 deleted).
- **One flight in two monthly files**: a flight leaving just after midnight on the 1st can appear in both
  months' files (2025 had one: ARG 1249, 2025-08-01 00:20, in the July and August files). Silver keeps one
  copy by a fixed rule (the file whose month matches the departure date wins), so a full run always gives the
  same answer. In an incremental run the other month is not reloaded, so the pipeline prints a warning instead.
- **Source values stay in Portuguese** (e.g. flight status `REALIZADO`/`CANCELADO`); all code and output
  column names are in English.

### Known limitations

- **No delay reasons**: the `Justificativa` column exists in the 2025 files but is empty in every row, so the
  pipeline cannot explain *why* a flight was late or cancelled. According to
  [ANAC's metadata](https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos/areas-de-atuacao/voos-e-operacoes-aereas/voo-regular-ativo-vra/62-voo-regular-ativo-vra), airlines stopped being required to report it
  in April 2020, when the regulation that demanded it (IAC 1504) was revoked.
- **Undocumented codes**: ANAC describes `Código DI` and `Código Tipo Linha` only as identifiers, without a
  list of values. Interpretations in this project (line type `N` = domestic passenger, DI `0` = regular
  flight) come from the data and common usage, not from an official dictionary.
- **Some implausible dates**: 0.11% of flights in 2025 (1,082) have a departure that cannot be right as
  published. Most are date typos: departures "3 to 24 h early" cluster at exactly one day early (the actual
  date is off by one), and one flight shows up "31 days late" after leaving 5 min early in the wrong month.
  Others, a day or more late, may be real. Silver keeps the published values and flags them
  (`delay_outlier`: 3 h or more early, or 24 h or more late); Gold still counts them as completed flights but
  leaves them out of delay metrics (`delay_outliers` column shows how many). It matters: a single typo pushed
  one small airline's January average delay from -7.8 to +302 minutes.

## Results

Full year **2025**: 1,006,113 flight records processed (every row of the 12 source files accounted for),
of which **789,693 scheduled domestic passenger flights** are in scope. "Delayed" = departure more than
15 min late, out of completed flights.

- **14.9% of domestic flights left late, and 1.77% were cancelled.** By ANAC's own, looser definition
  (more than 30 min late) the delay rate is 7.4%. The median flight actually left 2 min *early*.
- **GOL was the most punctual of the big three**: 12.9% delayed, vs 13.8% for Azul and 17.4% for LATAM.
  Cancellations ranged from 1.1% (GOL) to 1.7% (LATAM); the regional Azul Conecta cancelled 13.5% of its flights.
- **Delays snowball through the day**: 4.5% of 5 a.m. departures were late, against 20.0% at 5 p.m. and
  22.6% at 10 p.m. Friday was the worst day (17.5%), Saturday and Sunday the best (about 12%).
- **December was an outlier month**: 27.6% delayed, nearly double any other month of 2025 (11.3% to 16.6%).
  The data does not say why: the delay-reason column is empty (see *Known limitations*).
- **São Paulo/Guarulhos (GRU) stands out**: 24.6% of its departures were late, far above every other airport
  with 20,000+ departures (next: Congonhas 16.8%, Confins 15.7%). The **8 most delayed routes** (min. 1,000 flights) all depart
  from GRU, up to 34.6% on GRU → São Luís. Among the most reliable: Brasília ↔ Rio/Santos Dumont,
  about 6% each way over 4,300+ flights.
- **By state, São Paulo leads (19.2% of departures late)**, pulled up by Guarulhos; Tocantins has the lowest
  rate (6.5%). Rondônia is as high as São Paulo (19.4%) but on only 2,576 flights in the year.
- **The pipeline agrees with the source**: rebuilding ANAC's own delay category from our calculation
  matches in **99.97%** of 949,924 completed flights, all line types (`anac_crosscheck` table).

*Every figure above comes from `scripts/summarize_year.py`, which aggregates Silver with the same rules as
the Gold tables (scope, exclusion of implausible delays); the Gold tables themselves are monthly. The same
numbers, with charts, are on the [project page](https://m-calsavara.github.io/brazil-flights-pyspark/) (how it is built: [`docs/pages.md`](docs/pages.md)).*

## Next steps

- [x] **Delta Lake** for Bronze and Silver (incremental `--months` with `MERGE`, time travel): `tables.py`
- [x] Run on **Databricks** (serverless + Unity Catalog, Asset Bundle): `databricks.yml`, `docs/databricks.md`
- [ ] Orchestrate with **Airflow** (or Cloud Composer) to run monthly
- [x] Enrich with ANAC's aerodrome registry (city and state for each airport): `aerodromes.py`, `state_punctuality`

## Data source

[ANAC: Open Data](https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos), VRA dataset (Voo Regular Ativo).
The files in `tests/fixtures/` are **fictional**, created only for testing.
