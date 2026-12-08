# Running on Databricks (Free Edition)

The pipeline runs on Databricks **serverless** compute and keeps itself up to date: a weekly job downloads
new or republished files from the ANAC website and reprocesses only the months that changed. Everything on
the Databricks side is defined as code in a **Databricks Asset Bundle** ([`databricks.yml`](../databricks.yml)),
versioned in Git and created with one command.

Verified on 2026-12-08:
- full 2025 load: Bronze 1,006,113 rows and Silver 1,006,046 rows, the same as a local run, in 99 s;
  a SQL check of `gold_airline_punctuality` matched the local results to the last decimal;
- a refresh with nothing new took 40 s and skipped the pipeline;
- first weekly refresh: found January to October 2026 as new (852,373 rows), recognized the 2025 files as
  unchanged and merged only the 2026 months (852,268 rows inserted, nothing else touched);
- the yearly summary written by the job is identical to the one built locally.

## What is in the bundle

| Resource | Name | What it is |
|---|---|---|
| Schema | `workspace.brazil_flights` | Holds the tables: `bronze_vra`, `silver_flights`, `silver_aerodromes`, `gold_*` |
| Volume | `files` | Files: the raw ANAC CSVs (`raw/vra`, `raw/aerodromes`), the download manifest and the summary JSON |
| Job | `brazil-flights-monthly-refresh` | Weekly: download what changed, then run the pipeline for those months |
| Job | `brazil-flights-pipeline` | Bronze → Silver → quality → Gold, then the yearly summary |

```
brazil-flights-monthly-refresh (Mondays 06:00, São Paulo time)
  sync ──> has_changes ──(true)──> run_pipeline ──> commit
                                        ║
                                        ╚══> brazil-flights-pipeline: pipeline ──> summary
```

| Task | Type | What it does |
|---|---|---|
| `sync` | Python script (`jobs/sync_anac.py`) | Checks every monthly file of the previous and current year on the ANAC site with an HTTP HEAD request (date and size, no download). Downloads only the files that were republished, compares their SHA-256 with the previous copy and returns the months whose content really changed, as *task values*. Also refreshes the aerodrome registry. |
| `has_changes` | condition (if) | Stops the run when nothing changed. |
| `run_pipeline` | run another job | Starts the pipeline job with `months` = the changed months. |
| `commit` | Python script (`jobs/sync_anac.py --commit`) | Only after the pipeline succeeded: confirms the download manifest. Until then it stays *pending*, and if the pipeline failed the next run reports the same months again (with any new change), so a correction is never lost. |
| `pipeline` | Python script (`jobs/run_pipeline.py`) | The pipeline: incremental `MERGE` of the given months, or a full refresh when `months` is blank. |
| `summary` | Python script (`scripts/summarize_year.py`) | Writes `summary/summary_2025.json` to the volume (README results and project page). |

**Why weekly, and why check two years?** ANAC has no fixed publication day and republishes past months
without notice: in late 2026 every month from January to October was re-uploaded within two months (new
month files appear about one month later). A run with no changes costs a few seconds and skips the
pipeline. Downloading again does not mean reprocessing: a re-upload with identical bytes is not reported
as a change.

**Why can the job download, if Free Edition limits internet access?** Outbound access is limited to a
list of allowed sites; a test run showed that the ANAC sites are reachable from serverless compute. If that
changes, the `sync` task fails with a network error and the data stays as it was.

**Why tables and not Delta folders in the volume?** Unity Catalog volumes are for files. Unity Catalog
governs Delta data as tables (permissions, lineage, SQL access), and writing a Delta table to a volume path
is not the supported pattern. Managed tables also make the results queryable right away in the SQL editor.
The switch is one argument: `--tables workspace.brazil_flights` turns every layer into a catalog table
instead of a folder (`Paths` in `config.py`, `tables.py`); without it, the same code writes Delta folders,
which is how it runs locally and in the tests.

## What had to change for serverless

Serverless compute talks to Spark through **Spark Connect** (a client-server protocol). The DataFrame and
SQL APIs are the same, but a few lower-level features do not exist there. The code avoids all of them, so
the same code runs locally too:

| Feature not available | Used for | Replaced by |
|---|---|---|
| RDD API (`df.rdd`) | `spark.read.csv(lines.rdd...)` to parse CSV text after skipping the preamble | `from_csv` (same CSV parser, as a column function): `bronze.parse_csv_lines` |
| `sparkContext` / JVM access | listing files with the Hadoop FileSystem | the `binaryFile` source, keeping only the `path` column: `bronze.list_csv_files` |
| `df.cache()` | reusing the enriched Silver data across Gold tables | `spark.cached()`: caches where allowed, otherwise runs uncached (same result, just slower) |
| `spark.sql.timestampType` setting | making parsed times TIMESTAMP_NTZ (wall-clock, no time zone) | an explicit `.cast("timestamp_ntz")` with the session in UTC: `silver.to_timestamp` |

`tests/test_spark_connect.py` runs the file readers in a local Spark Connect session (which, like
serverless, refuses `.rdd`). Delta itself is not part of that test: Databricks provides it natively, and
the open-source Delta Connect plugin is still a preview.

The package is not pip-installed on Databricks (it would also install `pyspark` and `delta-spark` over the
platform's own versions): the job scripts put `src/` on the import path instead.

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

### 3. Deploy

```bash
databricks bundle validate
databricks bundle deploy          # schema, volume, both jobs, code; the weekly schedule is now active
```

### 4. First load

```bash
databricks bundle run monthly_refresh
```

The first run finds every file as new, downloads the previous and current year from ANAC (about 600 MB,
around 20 minutes) and loads them. Later runs only check dates and sizes, which takes seconds.

### 5. Use it

```sql
-- in the SQL editor
SELECT * FROM workspace.brazil_flights.gold_airline_punctuality WHERE ref_month = '2026-10';
DESCRIBE HISTORY workspace.brazil_flights.silver_flights;   -- WRITE, MERGE... (Delta time travel)
```

Reprocess chosen months by hand, or rebuild everything:

```bash
databricks bundle run pipeline --params months=2026-09,2026-10   # incremental MERGE
databricks bundle run pipeline                                   # full refresh
```

The output shows the same `[bronze]`, `[silver]`, `[quality]` and `[gold]` messages as a local run, plus
`[spark] cache not available` (expected on serverless).

Update the project page with the summary the job wrote, then commit it (see [`pages.md`](pages.md)):

```bash
databricks fs cp --overwrite dbfs:/Volumes/workspace/brazil_flights/files/summary/summary_2025.json docs/data/
```

Pause or resume the weekly schedule in the job page (*Schedules & Triggers*), or set `pause_status: PAUSED`
in `databricks.yml` and deploy again.

### 6. Clean up (optional)

`databricks bundle destroy` deletes the jobs, the volume (with the downloaded files) and the schema (with
every table).

## Limitations

- Free Edition limits (one SQL warehouse, 5 concurrent job tasks, daily compute quotas) are fine for this
  project's size (about 330 MB of CSVs a year). If a scheduled run hits a quota it fails, and the next one
  catches up (pending months are reported again until a pipeline run succeeds).
- The project page still needs one manual step (copy the summary JSON and commit), because GitHub Pages
  serves files from the repository.
