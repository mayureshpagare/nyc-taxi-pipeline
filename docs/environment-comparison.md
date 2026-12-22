# Environment comparison

The same pipeline (landing → Bronze → Silver → Gold → quality checks) runs in three environments. This page records what had to change between them, why, and what stayed the same. The local build and Databricks Free Edition are done; the cloud column will be added after Stage 3.

## Summary

| | Local (Stage 1) | Databricks Free Edition (Stage 2) |
|---|---|---|
| **Compute** | Spark 4.2 `local[*]`, 4 GB driver | Serverless (Spark Connect) |
| **Delta Lake** | `delta-spark` 4.4.1 via `configure_spark_with_delta_pip` | Built in |
| **Landing zone** | `data/landing/yellow/yyyy/mm/` | Volume `/Volumes/workspace/landing/files/yellow/yyyy/mm/` |
| **Tables** | Delta folders under `data/<layer>/` | Unity Catalog managed tables `workspace.<layer>.<table>` |
| **Idempotent write** | `replaceWhere` on a path | `writeTo(table).overwrite(condition)` |
| **Orchestration** | Airflow 3 in Docker | Databricks Job |
| **Passing the month between tasks** | XCom | Task values |
| **Re-running after a fix** | Clear the task with downstream | Repair run |
| **Dashboard** | Streamlit + DuckDB `delta_scan` | AI/BI dashboard on a SQL warehouse |
| **Code delivery** | Repo on disk, bind-mounted into Airflow | Git folder in the workspace, pulled by hand |
| **Cost** | ₹0 | ₹0 (Free Edition, daily compute quota) |

## What stayed the same

- **All transformation logic.** Silver rules, flags, the zone join, the four Gold tables and every quality check are plain functions that take and return DataFrames. None of them changed for Databricks.
- **The entry points.** Each step is still `python -m src.<step> --year --month`; on Databricks the launcher notebook calls the same `main()`.
- **The results.** 2024-01 and 2024-02 produce identical counts and revenue in both environments:

| Month | Bronze | Silver | Gold revenue | Quality |
|---|---|---|---|---|
| 2024-01 | 2,964,624 | 2,926,210 | $80,340,114.34 | 9 checks, 0 failed (volume drift skipped) |
| 2024-02 | 3,007,526 | 2,966,005 | $80,978,467.98 | 9 checks, 0 failed (volume drift +1.36%) |

## What changed, and why

### 1. Configuration: one override file

`config/databricks.yaml` holds only the differences (`storage: catalog`, the catalog name and the volume path). `--env databricks` merges it over `pipeline.yaml` key by key, so table names, rule limits and quality thresholds are defined once. Without `--env`, everything runs locally as before, so Airflow and the Streamlit dashboard needed no changes.

### 2. Storage: paths vs catalog tables

Locally a table is a folder; on Databricks it is a Unity Catalog name, and raw files live in a volume. `src/delta_io.py` hides the difference behind `TableRef`, which is either a path or a table name, and every layer reads and writes through it.

The idempotent write needed a different API. Locally each month is replaced with `replaceWhere` on a path. For catalog tables, `saveAsTable` with `replaceWhere` failed when re-running a month in a local simulation (an internal error while replacing the table). The catalog version uses `df.writeTo(table).overwrite(condition)` instead: same result (only that month's partition is replaced), and re-running January twice produced no duplicates.

### 3. The Spark session

Locally the code builds its own session with the Delta extensions, driver memory and the venv's Python. On Databricks a session already exists, so `get_spark` returns it and only sets the time zone to UTC. Two consequences:

- `configure_spark_with_delta_pip` is imported only for local sessions. Importing it at the top of the module is unnecessary on Databricks, where Delta is built in.
- `cache()` is skipped on serverless, where it is only a preview feature. Results are the same; some data is read twice.

### 4. Running a step: launcher notebook

Jobs run notebooks, not `python -m`. `databricks/run_step.py` maps a `step` parameter to a module, builds `sys.argv` (`--env databricks --year --month`), calls `main()` and turns a non-zero exit code into an exception, so the task goes red. It has no usable defaults: a mistyped parameter name (`steps` instead of `step`) made the job fail at once, where a default would have run the wrong step and reported success.

### 5. Orchestration: Airflow DAG vs Databricks Job

The chain is the same: `resolve_month → ingest → bronze → silver → gold → quality`.

| Concern | Airflow | Databricks Job |
|---|---|---|
| Scheduled month | Logical date minus `publish_lag_months` | `resolve_month` notebook, today minus the same lag |
| Manual month | DAG params `year`, `month` | Job parameters `target_year`, `target_month` |
| Sharing the month | XCom | `dbutils.jobs.taskValues` + `{{tasks.resolve_month.values.year}}` |
| One run at a time | `max_active_runs=1` | Maximum concurrent runs 1 (queued) |
| Retries | `ingest` only | `ingest` only; serverless auto-optimization turned off, since it can add retries |
| Schedule | `0 6 5 * *` (cron) | `0 0 6 5 * ?` (Quartz, starts with seconds), UTC, paused |
| Definition in Git | The DAG file is the definition | YAML exported from the UI (a reference copy, not deployed from Git) |

The job parameters can't be called `year` and `month`: on Databricks a job parameter overrides a task parameter with the same name, so blank defaults would replace the month that `resolve_month` worked out.

### 6. Dashboard: Streamlit vs AI/BI

Both read only Gold and `check_results`, and both show the same trust status, KPIs, charts and quality table. In Streamlit the month comparison is Python code; on Databricks it is SQL (a window over `year * 12 + month`), and a single Month filter is connected to all seven datasets. Streamlit is code reviewed in Git; the AI/BI dashboard is built in the UI and exported as JSON.

## Things to know about Databricks Free Edition

- **Daily compute quota.** Going over it stops compute until the next day. The job schedule stays paused, and runs are started by hand.
- **Limited outbound internet.** Only some domains are reachable. The TLC download site is (checked with a HEAD request, then a real 50.3 MB download).
- **Serverless only.** No cluster settings, no Maven packages, no RDD API. The pipeline didn't use any of these.
- **Floating-point totals differ slightly.** Revenue is a `DOUBLE` sum, and Spark splits the work differently on each system, so the order of addition changes. For January, Gold differs from Silver by $0.000010 locally and $0.000114 on Databricks. The quality check allows $0.01, which is why it doesn't compare with `==`.

## Development loop

Locally a change is tested in seconds from the terminal. On Databricks each change is committed, pushed, pulled into the Git folder and then run, and the job runs whatever is in that folder, including uncommitted edits. Logic was therefore developed and tested locally first; Databricks runs confirmed that the I/O layer works there.
