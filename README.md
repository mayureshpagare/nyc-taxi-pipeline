# NYC Taxi Lakehouse — Medallion Pipeline in Three Environments

An end-to-end data engineering project that ingests NYC TLC taxi trip data and processes it through a **Bronze → Silver → Gold** (medallion) architecture with PySpark and Delta Lake. The same pipeline is built three times — **locally**, on **Databricks Free Edition**, and on a **cloud trial** (Microsoft Fabric or GCP) — to show how the design carries across platforms.

> **Status:** 🚧 In progress — see [Progress](#progress)

---

## Why this project

- **Real-world data:** millions of NYC taxi trips per month, with real quality problems (negative fares, zero-distance trips, out-of-range timestamps).
- **Industry-standard design:** medallion architecture on Delta Lake, orchestrated and data-quality checked.
- **Portable by design:** one PySpark codebase running locally, on Databricks, and in the cloud, with the differences documented.

---

## Architecture

```mermaid
flowchart LR
    A[NYC TLC trip data<br/>monthly Parquet] --> B[Ingestion<br/>landing zone]
    B --> C[Bronze<br/>raw, as-is, Delta]
    C --> D[Silver<br/>cleaned, typed, deduped]
    D --> E[Gold<br/>business aggregates]
    E --> F[Dashboard]
```

| Layer | Purpose | Key rules |
|---|---|---|
| **Landing** | Raw files exactly as downloaded | Stored as `yellow/yyyy/mm/`; written atomically, skipped if already present |
| **Bronze** | Replayable raw history in Delta | No business logic; adds `_ingested_at`, `_source_file`; one partition per source month (`_source_year`, `_source_month`), replaced on re-run with `replaceWhere`; open to new source columns (additive schema evolution) |
| **Silver** | Trustworthy, analysis-ready trips | snake_case schema, logged drop rules and quality flags (zero distance, suspect duration, suspect distance), dedupe, `trip_duration_min`, pickup/dropoff borough and zone via a left join to TLC's zone lookup |
| **Gold** | Answers to business questions | Four tables per month: `daily_borough` (trips, revenue), `hourly_demand` (day of week × hour), `fare_per_mile` (by borough), `routes` (zone → zone, ranked). Reconciled to Silver before writing |

---

## The three builds

| | Stage 1 — Local | Stage 2 — Databricks | Stage 3 — Cloud |
|---|---|---|---|
| **Compute** | Apache Spark + `delta-spark` | Databricks Free Edition (serverless) | Fabric notebooks / Dataproc Serverless |
| **Storage** | Local folders | Unity Catalog volumes + managed tables | OneLake / Cloud Storage |
| **Orchestration** | Apache Airflow (Docker) | Databricks Jobs | Fabric Data Factory / Cloud Workflows |
| **Reporting** | DuckDB + Streamlit | Databricks SQL (AI/BI dashboard) | Power BI / BigQuery |
| **Cost** | ₹0 | ₹0 | Free-trial credit |

What changes between environments, and why, is in [`docs/environment-comparison.md`](docs/environment-comparison.md) (local vs Databricks so far; the cloud column follows Stage 3).

---

## Repository structure

```
.
├── README.md
├── PROMPT.md                     # Instructions for an AI pair-programmer
├── requirements.txt
├── config/
│   ├── pipeline.yaml             # Paths, table names, source URLs, rule and quality limits, publish lag
│   └── databricks.yaml           # Overrides for `--env databricks`: catalog tables, volume path
├── src/
│   ├── common.py                 # Project root, config loading (`--env`), layer paths, target month
│   ├── spark_session.py          # Local SparkSession with Delta, or the existing session on Databricks
│   ├── delta_io.py               # Read/write by path or catalog table; idempotent write per source month
│   ├── smoke_test.py             # Checks Spark + Delta can write and read
│   ├── ingest/                   # Download raw files to landing
│   │   └── zones.py              # Download the taxi-zone lookup CSV (reference data)
│   ├── bronze/                   # Landing → Bronze Delta table (+ metadata columns)
│   ├── silver/                   # Bronze → Silver: rules, flags, dedupe, zone names
│   │   └── zones.py              # Zone lookup → Silver zones table; join helper
│   ├── gold/                     # Silver → four aggregate tables + reconciliation checks
│   └── quality/                  # Independent cross-layer checks → check_results table
├── orchestration/
│   └── airflow/
│       ├── Dockerfile            # Airflow 3 image + Java 17 + pipeline packages
│       ├── docker-compose.yaml   # Postgres, api-server, scheduler, dag-processor (LocalExecutor)
│       ├── requirements.txt      # Packages the pipeline needs inside the container
│       └── dags/                 # nyc_taxi_monthly (per month), nyc_taxi_zones (reference data)
├── databricks/
│   ├── run_step.py               # Launcher notebook: runs one pipeline step
│   ├── resolve_month.py          # First job task: picks the month, shares it via task values
│   └── nyc_taxi_monthly.job.yaml # Job definition exported from the Databricks UI
├── cloud/                        # Stage 3 pipeline definitions
├── dashboard/
│   ├── queries.py                # DuckDB views over Gold + check_results (no UI code)
│   ├── app.py                    # Streamlit UI: month picker, KPIs, charts, quality banner
│   └── nyc_taxi.lvdash.json      # Databricks AI/BI dashboard, exported from the UI
├── docs/
│   ├── environment-comparison.md # What changed between local and Databricks, and why
│   ├── dashboard.png             # Streamlit dashboard screenshot (2024-01)
│   └── databricks-dashboard.png  # Databricks dashboard screenshot (2024-02)
└── data/                         # Git-ignored: landing/, bronze/, silver/, gold/, quality/
```

---

## Getting started (Stage 1 — local)

### Prerequisites

- Python 3.10+
- Java (required by Spark — check the version your Spark release supports)
- Docker (for Airflow)

### Setup

```bash
git clone <this-repo>
cd <this-repo>
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt                      # pyspark, delta-spark, duckdb, ...
```

> `pyspark` and `delta-spark` versions must be compatible — check the Delta Lake release notes before pinning.

### Run the pipeline for one month

```bash
# once (and whenever TLC updates the zone lookup)
python -m src.ingest.zones
python -m src.silver.zones

# per month
python -m src.ingest --year 2024 --month 1
python -m src.bronze --year 2024 --month 1
python -m src.silver --year 2024 --month 1
python -m src.gold --year 2024 --month 1
python -m src.quality --year 2024 --month 1   # cross-layer checks; exits 1 on an error
```

### Run with Airflow

```bash
cd orchestration/airflow
# one-time: create .env (git-ignored) with AIRFLOW_UID=50000, POSTGRES_PASSWORD and AIRFLOW_JWT_SECRET
#   generate secrets with: python -c "import secrets; print(secrets.token_urlsafe(32))"
docker compose up -d --build
# Open http://localhost:8080
```

1. Unpause and trigger `nyc_taxi_zones` once (zone lookup → Silver zones table).
2. Unpause `nyc_taxi_monthly`. It runs `resolve_month → ingest → bronze → silver → gold → quality`, each task being the same `python -m src.<stage>` command as above. The repo is bind-mounted into the containers, so code changes apply on the next run without a rebuild.
3. To load a specific month, trigger it with params `{"year": 2024, "month": 2}`.

**How the DAG picks the month.** The schedule runs on the 5th of each month. TLC publishes about two months late, so a scheduled run processes the run date minus `orchestration.publish_lag_months` (a run on 5 December loads October). Manual params override this. `catchup` is off and `max_active_runs` is 1, so Spark jobs never compete for memory. A failing stage exits non-zero, Airflow marks the task failed, and downstream stages don't run.

**Lessons from the first runs:**

- **Schema drift:** 2025+ files add `cbd_congestion_fee` and `request_source`. Bronze accepts new columns (`mergeSchema`, additive only, so a type change still fails) and older months read them as null. Silver selects its columns explicitly, so its schema doesn't change.
- **Memory:** a 4.4 M-row month ran out of Spark's default 1 GB heap. `spark.driver.memory` is now 4g, overridable with `SPARK_DRIVER_MEMORY`.
- **Slow network builds:** Java is copied from the `eclipse-temurin` image instead of apt, and PySpark can be installed from a local wheel in `orchestration/airflow/wheels/` (git-ignored).

### Open the dashboard

```bash
# from the project root, venv active ("python -m" puts the project root on the import path)
python -m streamlit run dashboard/app.py
# Open http://localhost:8501
```

---

## Running on Databricks (Stage 2)

The same `src/` code runs on Databricks Free Edition. `--env databricks` merges `config/databricks.yaml` over `pipeline.yaml`, which switches the layers from local folders to Unity Catalog tables (`workspace.<layer>.<table>`) and the landing zone to a volume.

**One-time setup**

1. In the SQL editor, create the schemas and the landing volume:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.landing;
   CREATE SCHEMA IF NOT EXISTS workspace.bronze;
   CREATE SCHEMA IF NOT EXISTS workspace.silver;
   CREATE SCHEMA IF NOT EXISTS workspace.gold;
   CREATE SCHEMA IF NOT EXISTS workspace.quality;
   CREATE VOLUME IF NOT EXISTS workspace.landing.files;
   ```
2. Clone this repo as a **Git folder** in the workspace.
3. Open `databricks/run_step`, attach serverless compute, and run the steps `ingest_zones` and `silver_zones` once.

**The monthly job.** `nyc_taxi_monthly` runs `resolve_month → ingest → bronze → silver → gold → quality`, the same chain as the Airflow DAG. [`databricks/nyc_taxi_monthly.job.yaml`](databricks/nyc_taxi_monthly.job.yaml) is its definition, exported from the UI; replace `<your-user>` in the paths before reusing it.

- **Choosing the month:** set the job parameters `target_year` and `target_month`, or leave both blank to use today minus `orchestration.publish_lag_months`.
- **Why they aren't called `year` and `month`:** job parameters override task parameters with the same name, so blank ones would replace the month that `resolve_month` worked out.
- **Missing parameters fail:** `run_step` has no usable defaults. This caught a real mistake: a task parameter typed `steps` instead of `step` stopped the job at `gold`, where a default would have run the wrong step and gone green.
- **Schedule:** 06:00 UTC on the 5th, currently paused, because every run uses the daily Free Edition compute quota. Free Edition limits outbound internet access, but the TLC site is reachable: the job downloaded 2024-02 (50.3 MB) into the volume. If that ever changes, upload the month's file to the volume under `yellow/yyyy/mm/`; `ingest` then skips the download.

**The dashboard.** [`dashboard/nyc_taxi.lvdash.json`](dashboard/nyc_taxi.lvdash.json) is an AI/BI dashboard over the same Gold tables and `quality.check_results` as the Streamlit app. To reuse it, go to **Dashboards → Import dashboard from file** and attach your SQL warehouse.

- **Seven datasets, one filter:** each dataset has a `month_label` column (`2024-02`), and a single Month filter is connected to all seven. The datasets are small enough that the filter runs in the browser without re-querying the warehouse.
- **Month-over-month change** uses a window over `year * 12 + month` with `RANGE BETWEEN 1 PRECEDING AND 1 PRECEDING`, so the change is only shown when the calendar month before is loaded. `lag()` would compare with whichever month was loaded before it.
- **Trust status:** `TRUSTED`, `DO NOT TRUST` (an error-level check failed) or `NOT CHECKED` (no quality results), so a month without checks can't look trustworthy.
- Values for 2024-02 match the Streamlit dashboard: 2,966,005 trips (+1.36%), $80,978,467.98 revenue (+0.79%), $5.72 per mile.

![Databricks dashboard for February 2024](docs/databricks-dashboard.png)

---

## Data quality

Row counts reconciled between layers (each run fails if they differ):

| Month | Landing | Bronze | Silver | Gold (sum of trips) | Gold revenue (`total_amount`) |
|---|---|---|---|---|---|
| 2024-01 | 2,964,624 | 2,964,624 | 2,926,210 | 2,926,210 | $80,340,114.34 |
| 2024-02 | 3,007,526 | 3,007,526 | 2,966,005 | 2,966,005 | $80,978,467.98 |
| 2024-03 | 3,582,628 | 3,582,628 | 3,522,732 | 3,522,732 | $98,291,190.99 |
| 2026-10 | 4,366,094 | 4,366,094 | 4,347,799 | 4,347,799 | $139,975,373.31 |

2024-01 and 2024-02 were run both by hand and through Airflow with identical results; 2024-03 was triggered manually in Airflow (+18.77% trips on February, inside the ±30% drift limit); 2026-10 was loaded by Airflow's scheduled run. The Databricks Job has also loaded 2024-01 and 2024-02, with the same results as the local runs.

Silver-layer rules for January 2024, applied in this order. A row that breaks several rules is counted under the first one. Counts come from the `silver/_rule_counts` metrics table, which each run writes.

| Rule | Action | Rows | % of month |
|---|---|---|---|
| Null pickup or dropoff time | Drop | 0 | 0.0000% |
| Pickup outside the file's month | Drop | 18 | 0.0006% |
| Dropoff before pickup | Drop | 56 | 0.0019% |
| Null or negative distance | Drop | 0 | 0.0000% |
| Zero or negative fare | Drop | 38,340 | 1.2933% |
| Duplicates (all trip columns identical) | Drop | 0 | 0.0000% |
| Zero trip distance (`is_zero_distance`) | Flag | 56,569 | 1.9081% |
| Trip longer than 24 h (`is_suspect_duration`) | Flag | 15 | 0.0005% |
| Impossible distance (`is_suspect_distance`) | Flag | 1,123 | 0.0379% |

**Drop what's impossible, flag what's suspicious.** Zero-distance trips were dropped at first, but profiling showed that 34,251 of them start and end in different zones, and together they carry **$1.86 M** in fares (about 2% of January's revenue). Usually it's the distance reading that failed, not the trip, so they're kept and flagged. Revenue and trip counts include them, while fare per mile and distance rankings exclude them. Trips longer than 24 hours are flagged because the meter charges waiting time: one trip lasted 6.5 days but cost only $30.30, which points to a meter left running. The 24-hour limit is set in `config/pipeline.yaml`.

Each run reconciles `bronze = silver + dropped` (flagged rows stay in Silver) and fails if that doesn't hold, or if assertions on the written data break (for example, null or negative trip durations).

**Zone lookup join.** Borough and zone names come from TLC's 265-row zone lookup, joined twice (once for pickup, once for dropoff) as left broadcast joins. Two guards stop the join from adding rows (fan-out): the run fails if the lookup has a duplicate `location_id`, or if the row count changes across the join. TLC's own "Unknown" (ID 264) and "N/A" (ID 265) are kept as text, so that a null borough only ever means the ID wasn't in the lookup. For January 2024, 0 IDs were missing from the lookup, 10,216 pickups were "Unknown" and 1,512 were "N/A"; Manhattan accounts for 89% of pickups (2,615,873).

**Gold checks.** Before writing, each Gold run checks that `sum(trips)` in `daily_borough` and in `hourly_demand` equals the Silver row count for the month, that `revenue_usd` matches Silver's `total_amount` to within $0.01, and that no grouping key is null. Sums are stored unrounded, so these checks are exact. Revenue is `total_amount` (fare + tips + tolls + surcharges); `fare_usd` holds the metered fare alone. Fare per mile is `sum(fare) / sum(distance)`, not an average of per-trip ratios, which very short trips would distort.

**Impossible distances.** Some odometer readings can't be real: one January trip records 312,722 miles in 13 minutes for a $14.46 fare. A trip is flagged `is_suspect_distance` if any of these hold:

- it's longer than 100 miles;
- it records miles in zero minutes;
- its average door-to-door speed is over 80 mph. NYC's default speed limit is 25 mph and its highways are 45–55 mph, so a whole-trip average over 80 isn't credible.

Both limits are in `config/pipeline.yaml`. Zero-distance trips are left to `is_zero_distance`, so the two flags never overlap. In January, 1,123 trips are flagged. They carry 1.27 M miles, about 12% of all recorded miles, but only $60 K in fares. Their fares look genuine, so they're kept for revenue and trip counts and excluded only from `fare_per_mile` and the route distances. That moves Brooklyn's fare per mile from $1.94 to $4.68, and Manhattan's from $5.49 to $6.46. Lower limits were tested and rejected:

- A 50-mile cap would have flagged 333 real airport-to-outside-NYC trips.
- Raising the speed cap to 120 mph would have let through 128 trips, most of them under a minute long.

**Independent quality checks.** Each layer checks its own output before writing, but those checks only hold at the moment the layer runs. If Silver is rebuilt later without re-running Gold, the layers drift apart and no check fires. `python -m src.quality` runs after Gold as a separate auditor: it reads every layer for the month and checks that they still agree. Each check has a severity:

| Severity | Meaning | Checks | On failure |
|---|---|---|---|
| Error | Always a bug | Landing = Bronze; Bronze = Silver + dropped; Gold `sum(trips)` = Silver (two tables); Gold revenue within $0.01; Silver expectations (no null timestamps or flags, fare > 0, distance and duration ≥ 0, pickup in the source month) | Run exits 1 |
| Warning | Unusual, but could be real | Zone IDs missing from the lookup; drop rate above 5%; row count more than ±30% from the previous month | Logged and stored; run still exits 0 |

Zone coverage is a warning rather than an error because Silver keeps unmatched zone IDs on purpose (TLC can use a new ID before it updates the lookup). Failing on every oddity would teach people to ignore failures, so only checks that are always a bug stop the run. Every result is written to `data/quality/check_results` (one row per check per month, replaced on re-run) with its observed and expected values, so warnings stay visible to the dashboard. Limits are in `config/pipeline.yaml`. January and February 2024 pass all checks; January's month-over-month check is skipped because there's no December 2023 to compare with, and February is +1.36% on January.

---

## Results

![Dashboard for January 2024](docs/dashboard.png)

The dashboard (Streamlit) reads only the Gold tables and `check_results`, through DuckDB's `delta_scan`. DuckDB runs inside the Python process, with no JVM or cluster, so each click is a query of a few milliseconds over a few thousand pre-aggregated rows. Spark stays for the heavy batch transforms. Each query reads the latest committed Delta version, so a month that Airflow is rewriting never shows half-written. The banner at the top shows whether the selected month passed every error-level quality check, so a suspect month can't look trustworthy.

**Key findings (January 2024):**

- **Yellow taxis are a Manhattan service.** 89.4% of pickups are in Manhattan and 9.1% in Queens, mostly the JFK and LaGuardia airports. The other boroughs together are about 1.5%.
- **Demand follows the evening commute.** The busiest hour is Wednesday 18:00 (37,454 trips in the month) and the quietest is Tuesday 03:00 (921), a 40× swing. Hours are New York local time, because TLC timestamps carry no time zone. The quietest days were Sunday 7 January (66,551 trips) and Monday 15 January, Martin Luther King Jr. Day.
- **Manhattan costs the most per mile.** $6.46 per mile against $4.68 in Brooklyn and $4.13 in Queens. Short trips in slow traffic still pay the time-based part of the fare, so the cost per mile rises. Newark Airport (EWR) shows $20.09, but that is from only 42 trips. The chart's tooltip shows the trip count behind each bar so a small sample isn't mistaken for a pattern.

---

## Progress

- [x] **Stage 1 — Local build:** ingestion, medallion layers, Airflow DAG, dashboard
  - [x] Environment + Delta smoke test
  - [x] Ingest to landing
  - [x] Bronze
  - [x] Silver (rules, flags, zone lookup)
  - [x] Gold (daily borough, hourly demand, fare per mile, routes)
  - [x] Data-quality checks (independent cross-layer audit, errors vs warnings)
  - [x] Airflow DAG (Docker, monthly schedule with publication lag, manual month params)
  - [x] Dashboard (Streamlit + DuckDB over Gold, quality banner)
- [ ] **Stage 2 — Databricks Free Edition:** Unity Catalog tables, Databricks Job, SQL dashboard
  - [x] One codebase for local paths and Unity Catalog tables (`--env`)
  - [x] Launcher notebook and Databricks Job, including the quality checks (2024-01 and 2024-02 match the local results)
  - [x] Job definition in Git
  - [ ] Monthly schedule switched on
  - [x] Databricks SQL dashboard (AI/BI, exported to Git)
- [ ] **Stage 3 — Cloud sprint:** cloud ingestion, Spark layers, evidence captured, resources torn down
- [ ] Environment comparison written up (local vs Databricks done; cloud after Stage 3)

---

## Data source

[NYC Taxi & Limousine Commission — TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Published monthly in Parquet format, typically with a two-month delay.

## Author

Mayuresh Pagare — [LinkedIn](https://linkedin.com/in/mayuresh-pagare) · [GitHub](https://github.com/mayureshpagare)