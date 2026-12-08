# Roadmap: how to study and grow this project

This file is for you (delete it before going public, or keep it as a project log).
The goal is to **understand every part** before publishing: interviewers will ask why
each decision was made.

## Stage 1: run and explore (1–2 days)

1. Run the tests: `make test`. Everything should pass.
2. Download 2 or 3 months: `make data YEAR=2025 MONTHS=1-3` and run `make pipeline`.
3. Open a notebook (or `pyspark` in the terminal) and explore each layer:
   ```python
   from flights.spark import create_spark
   spark = create_spark()
   bronze = spark.read.format("delta").load("data/bronze/vra")
   bronze.printSchema()
   bronze.show(5, truncate=False)
   ```
   Compare Bronze, Silver and Gold. What changed in each one?

## Stage 2: understand the code, file by file

Read in this order and try to answer the questions:

| File | Questions to answer |
|---|---|
| `config.py` | Why is the base path configurable? What changes between local folders and Unity Catalog tables? |
| `bronze.py` | Why read as text first? Why does the month come from the file name? What does `unionByName(allowMissingColumns=True)` do? |
| `columns.py` + `silver.select_columns` | Why `coalesce` across name variants? (Hint: run `test_canonical_columns_across_formats` and see.) |
| `silver.py` | Why `try_to_timestamp` instead of `to_timestamp`? (Hint: Spark 4 ANSI mode.) Why drop invalid rows **before** computing delays? |
| `quality.py` | Why compute every rule in one aggregation instead of one `count()` per rule? |
| `tables.py` | What does `replaceWhere` do that a plain `overwrite` would not? |
| `gold.py` | What's the difference between `groupBy` and `Window`? Why `.cache()` the Silver table? Why `coalesce(1)` on write? |

Spark concepts worth studying here: *lazy evaluation* (transformations vs actions),
partitioning, `cache`, *shuffle* (what a `groupBy` triggers), *window functions*.

## Stage 3: make a change of your own

A project where you only ran someone else's code won't convince anyone. Ideas, from easiest to hardest:

1. **New Gold table**: average delay by month of the year (seasonality: are July and December holidays worse?).
2. **New quality rule**: negative flight duration or longer than 12 hours.
3. ~~**Enrichment**: download ANAC's public aerodrome registry and *join* it to get each airport's city and state.~~
   Done: `src/flights/aerodromes.py` and the `state_punctuality` Gold table.
4. ~~**Delta Lake** instead of Parquet.~~
   Done: `src/flights/tables.py`, `MERGE` in `silver.py`, incremental `--months`.
   Questions to answer: why `MERGE` in Silver but `replaceWhere` in Bronze? Why is Gold rebuilt in full?
   What does `record_hash` save? What does `versionAsOf` show after a reload?
5. ~~**Scheduled refresh**~~ Done with Databricks Jobs (`databricks.yml`, `jobs/sync_anac.py`).
   Questions to answer: why weekly if ANAC publishes monthly? Why compare SHA-256 after the HEAD request?
   Why is the manifest committed only after the pipeline succeeds?

For each change: write the test first (or alongside), then run `make test` and `make lint`.

## Stage 4: publish

1. Create a public GitHub repository and push the code.
2. Replace `YOUR-USERNAME` in the README badge with your username.
3. Check that CI is green in the *Actions* tab.
4. Run with 12 months of data and **fill in the Results section** of the README with real findings.
5. (Optional) Add a screenshot of the Databricks job run (sync → has_changes → run_pipeline) and a SQL query.
6. Pin the repository on your profile and post 2–3 findings on LinkedIn.

### Commit tip

Instead of one giant "initial commit", push in pieces. It shows your process:

```
feat: Bronze ingestion of VRA CSV files
feat: cleaning and typing in the Silver layer
test: Silver tests with fictional data
feat: data quality checks
feat: Gold punctuality tables
ci: GitHub Actions with lint and tests
feat: Databricks bundle with a weekly refresh job
docs: README with architecture and results
```
