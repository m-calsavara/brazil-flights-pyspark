# Running on Databricks (Free Edition)

The same pipeline code runs on Databricks **serverless** compute, deployed with a
**Databricks Asset Bundle** ([`databricks.yml`](../databricks.yml)): the schema, the volume and the job
are defined as code, versioned in Git, and created with one command.

Verified on 2026-12-08 with the full 2025 data: Bronze 1,006,113 rows and Silver 1,006,046 rows, the
same as the local run, in 99 s. A SQL check of the Gold table `gold_airline_punctuality` matched the local
results to the last decimal.

## What runs where

| | Local / Dataproc | Databricks |
|---|---|---|
| Raw CSVs | `data/raw/...` or `gs://bucket/raw/...` | volume `/Volumes/workspace/brazil_flights/files/raw/...` |
| Bronze, Silver | Delta tables in folders | Unity Catalog managed tables (`workspace.brazil_flights.bronze_vra`, `silver_flights`, `silver_aerodromes`) |
| Gold | Parquet folders (for `bq load`) | managed Delta tables (`gold_airline_punctuality`, ...) |
| Spark and Delta | `pyspark` + `delta-spark` from `pyproject.toml` | provided by the platform (nothing is pip-installed) |

The switch is one argument: `--tables workspace.brazil_flights` turns every layer after the raw files into
a catalog table instead of a folder (`Paths` in `config.py`, `tables.py`).

**Why tables and not Delta folders in the volume?** Unity Catalog volumes are for files. Unity Catalog
governs Delta data as tables (permissions, lineage, SQL access), and writing a Delta table to a volume
path is not the supported pattern. Managed tables also make the results queryable right away in the
SQL editor.

## What had to change for serverless

Serverless compute talks to Spark through **Spark Connect** (a client-server protocol). The DataFrame and
SQL APIs are the same, but a few lower-level features do not exist there. The code avoids all of them,
so the same code also runs locally and on Dataproc:

| Feature not available | Used for | Replaced by |
|---|---|---|
| RDD API (`df.rdd`) | `spark.read.csv(lines.rdd...)` to parse CSV text after skipping the preamble | `from_csv` (same CSV parser, as a column function): `bronze.parse_csv_lines` |
| `sparkContext` / JVM access | listing files with the Hadoop FileSystem | the `binaryFile` source, keeping only the `path` column: `bronze.list_csv_files` |
| `df.cache()` | reusing the enriched Silver data across Gold tables | `spark.cached()`: caches where allowed, otherwise runs uncached (same result, just slower) |
| `spark.sql.timestampType` setting | making parsed times TIMESTAMP_NTZ (wall-clock, no time zone) | an explicit `.cast("timestamp_ntz")` with the session in UTC: `silver.to_timestamp` |

`tests/test_spark_connect.py` runs the file readers in a local Spark Connect session (which, like
serverless, refuses `.rdd`). Delta itself is not part of that test: Databricks provides it natively,
and the open-source Delta Connect plugin is still a preview.

## Step by step

### 1. Account and workspace

Sign up at <https://www.databricks.com/learn/free-edition>. Free Edition needs no cloud account and no
credit card; the workspace is created at sign-up. (Not the 14-day trial, which asks for a cloud account.)
Free Edition allows one workspace per account: if you delete it, you may not be able to create another
one with the same account.

### 2. Databricks CLI

```bash
winget install Databricks.DatabricksCLI        # Windows; macOS: brew install databricks/tap/databricks
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile DEFAULT
```

The login opens the browser (OAuth): no token to copy or store. The workspace address is kept in your
local CLI profile, not in the repository.

### 3. Deploy (schema, volume, job, code)

```bash
databricks bundle validate
databricks bundle deploy
```

### 4. Upload the raw files

Free Edition only reaches a short list of internet sites, so the job cannot download from ANAC.
Download locally (`make data YEAR=2025`) and upload to the volume:

```bash
databricks fs cp -r --overwrite data/raw/vra        dbfs:/Volumes/workspace/brazil_flights/files/raw/vra
databricks fs cp -r --overwrite data/raw/aerodromes dbfs:/Volumes/workspace/brazil_flights/files/raw/aerodromes
```

### 5. Run

```bash
databricks bundle run pipeline                              # full refresh
databricks bundle run pipeline --params months=2025-12      # incremental: MERGE of one month
```

The output shows the same `[bronze]`, `[silver]`, `[quality]` and `[gold]` messages as a local run, plus
`[spark] cache not available` (expected on serverless). Then query the results in the SQL editor:

```sql
SELECT * FROM workspace.brazil_flights.gold_airline_punctuality WHERE ref_month = '2025-12';
DESCRIBE HISTORY workspace.brazil_flights.silver_flights;   -- WRITE, MERGE... (Delta time travel)
```

### 6. Clean up (optional)

`databricks bundle destroy` deletes the job, the volume (with the uploaded files) and the schema
(with every table). Free Edition has no cost, but it has daily usage quotas.

## Not verified / limitations

- Free Edition limits (one SQL warehouse, 5 concurrent job tasks, daily quotas) are fine for this
  project's size (about 330 MB of CSVs a year).
- The job runs on demand. A monthly schedule can be added to the job in `databricks.yml`
  (`schedule: quartz_cron_expression ...`), but the new month's file still has to be uploaded first.
