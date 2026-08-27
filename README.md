# E-commerce Data Warehouse Pipeline

A batch data engineering pipeline that generates synthetic e-commerce
events, lands them in a raw Postgres schema, transforms them through
dbt into analytics-ready marts, orchestrates the whole flow with
Airflow, and serves the results through a FastAPI + React dashboard.

## Architecture

```
                     ┌────────────────────────┐
                     │   Airflow Scheduler     │
                     │  (ecommerce_daily_      │
                     │   pipeline DAG, 02:00   │
                     │   UTC)                  │
                     └────────────┬────────────┘
                                  │ orchestrates
                                  ▼
 ┌───────────┐   generates   ┌───────────────┐   INSERT   ┌───────────────────┐
 │  Synthetic │ ───────────▶ │ ingest_events  │ ─────────▶ │  raw.*  schema     │
 │  events    │              │     .py        │            │  (orders, users,   │
 └───────────┘               └───────────────┘            │   page_views)      │
                                                            └─────────┬──────────┘
                                                                      │ dbt run --select staging
                                                                      ▼
                                                            ┌───────────────────┐
                                                            │  staging.* schema  │
                                                            │  (stg_orders,      │
                                                            │   stg_users)       │
                                                            └─────────┬──────────┘
                                                                      │ dbt run --select marts
                                                                      ▼
                                                            ┌───────────────────┐
                                                            │  marts.* schema    │
                                                            │  (daily_revenue,   │
                                                            │   user_cohorts)    │
                                                            └─────────┬──────────┘
                                                                      │ dbt test  →  freshness_check
                                                                      ▼
                                                            ┌───────────────────┐
                                                            │  FastAPI backend   │
                                                            │  (backend/main.py) │
                                                            │  reads marts.*,    │
                                                            │  proxies Airflow   │
                                                            │  REST API          │
                                                            └─────────┬──────────┘
                                                                      │ REST / JSON
                                                                      ▼
                                                            ┌───────────────────┐
                                                            │  React dashboard   │
                                                            │  (DataWarehouse    │
                                                            │   Dashboard.jsx)   │
                                                            │  KPIs, revenue     │
                                                            │  trend, cohort     │
                                                            │  heatmap, pipeline │
                                                            │  status            │
                                                            └───────────────────┘
```

**Flow in one line:** synthetic events → `ingest_events.py` → `raw` schema
→ dbt (staging → marts) → `marts` schema → FastAPI → React.

## Tech Stack

| Layer                | Technology                                   | Purpose                                              |
|-----------------------|-----------------------------------------------|-------------------------------------------------------|
| Orchestration          | Apache Airflow 2.8 (LocalExecutor)            | Schedules and sequences the daily pipeline run        |
| Ingestion              | Python 3.12, `psycopg2`                       | Generates synthetic events, bulk-loads into `raw.*`    |
| Transformation         | dbt-postgres 1.7                              | SQL transforms: `raw` → `staging` → `marts`, plus tests |
| Warehouse              | PostgreSQL 16                                 | Single database, three logical schemas                |
| Queue / backend broker | Redis 7                                       | Airflow's Celery-compatible broker dependency          |
| API                    | FastAPI 0.111, Uvicorn, Pydantic 2            | Serves mart data as JSON, proxies Airflow run status   |
| Frontend               | React 18, Create React App (react-scripts 5)  | Dashboard: KPI tiles, revenue chart, cohort heatmap    |
| Frontend serving       | nginx (multi-stage Docker build)              | Serves the static CRA build in production              |
| Containerization       | Docker Compose                                | Runs the entire stack locally with one command         |

## Key Engineering Concept: dbt Models vs. Microservices

A common instinct when building a "pipeline" is to reach for services —
a transform service, a validation service, an aggregation service —
each with its own deployment, API, and runtime. For batch analytics
workloads, that instinct is usually wrong. dbt inverts the model:
instead of moving data between services, you push SQL *into* the
warehouse and let the warehouse engine do the compute. Each dbt model
(`stg_orders`, `stg_users`, `daily_revenue`, `user_cohorts`) is a
`SELECT` statement plus a materialization strategy (view vs. table).
There's no service to deploy, no network hop between transform steps,
and no serialization overhead — the database's query planner is the
execution engine. This is dramatically simpler to operate for
workloads that are inherently batch and SQL-shaped, and it scales with
the warehouse rather than with a fleet of stateless pods.

The concept that makes this safe at scale is **data lineage** combined
with **idempotent transforms**. dbt builds a DAG from `ref()` calls
between models — `daily_revenue` declares that it reads from
`stg_orders`, and dbt resolves the build order automatically and can
render the full dependency graph (`dbt docs generate`). That lineage
is what lets you answer "what breaks if I change this column" without
grepping through microservice call graphs. Idempotency is the other
half: every model here is a pure `SELECT` over its upstream sources,
materialized as a table via `CREATE TABLE AS` (or `MERGE`/incremental
strategies for larger volumes). Re-running `dbt run` for the same day
produces the same output — there's no "did this event already get
processed" state to track, because the model recomputes from the
source of truth rather than mutating in place. That property is what
makes the `freshness_check` → retry → re-run pattern in the DAG safe:
Airflow can retry a failed dbt task without fear of double-counting
revenue.

Where microservices *do* win is independent scaling, polyglot logic,
and team-boundary isolation — none of which this workload needs. A
daily batch job with a single consumer (the FastAPI read layer) is a
case where a service mesh would add operational surface area (health
checks, service discovery, distributed tracing) without adding
capability. The trade-off flips once transforms need sub-second
latency, custom ML inference per row, or ownership split across teams
that can't share a warehouse — at that point extracting a transform
into its own service, with dbt handling only the batch-safe parts,
is the right call. Knowing which side of that line a given transform
sits on is the actual skill; defaulting to services because "that's
how we build things" is the overengineering trap this project
deliberately avoids.

## Airflow DAG: `ecommerce_daily_pipeline`

Defined in `airflow/dags/ecommerce_pipeline_dag.py`, scheduled at
`0 2 * * *` (02:00 UTC daily), `catchup=False`, `max_active_runs=1`.

**Task dependency chain (strictly linear by design — no fan-out
races against the mart table):**

```
ingest_raw_data
      │  PythonOperator — generates synthetic orders/users/page_views,
      │  bulk-inserts into raw.*, pushes row counts to XCom.
      ▼
dbt_run_staging
      │  BashOperator — `dbt run --select staging`
      │  Materializes stg_orders, stg_users as views.
      ▼
dbt_run_marts
      │  BashOperator — `dbt run --select marts`
      │  Builds daily_revenue and user_cohorts tables.
      ▼
dbt_test_marts
      │  BashOperator — `dbt test --select marts`
      │  Runs dbt schema + data tests (not-null, uniqueness, etc.)
      ▼
freshness_check
      │  PythonOperator — queries marts.daily_revenue for today's
      │  execution date; raises AirflowException if zero rows land,
      │  failing the DAG loudly rather than serving stale data.
      ▼
notify_complete
   PythonOperator — posts a Slack webhook (or logs) with row counts
   and run metadata. trigger_rule="all_success" — only fires if every
   upstream task succeeded.
```

**Retry logic:** every task inherits `DEFAULT_ARGS` — 3 retries,
5-minute base delay with exponential back-off (`retry_exponential_
backoff=True`), capped at a 30-minute max delay, and a 20-minute
per-task execution timeout. `email_on_failure=True` alerts
`ALERT_EMAIL` (or the default `data-alerts@company.io`) on final
failure. `max_active_runs=1` prevents a slow-running or retried DAG
run from overlapping with the next day's scheduled run and clobbering
the mart tables mid-write.

## Backfill Strategy

The DAG ships with `catchup=False` deliberately: on first deploy you
do **not** want Airflow to replay every historical `execution_date`
between `start_date` and now, because `ingest_events.py` generates
*synthetic* data — replaying it would fabricate a fake multi-day
history rather than backfill real gaps. For a production version of
this pipeline backed by a real event source, the strategy would be:

1. Set `catchup=True` and a fixed historical `start_date` so Airflow
   enumerates one `dag_run` per missed `execution_date`.
2. Keep `max_active_runs` at 1 (or a small number, e.g. 3–5) so
   backfill runs don't overwhelm the warehouse or violate the
   idempotent-write assumption dbt relies on — each run's `dbt run`
   is scoped to that run's logical date via `--vars '{"run_date": ...}'`
   or an incremental model's `is_incremental()` filter.
3. Because every dbt model here is a pure re-computable `SELECT`
   (see the lineage/idempotency discussion above), re-running the same
   `execution_date` twice is safe — it overwrites rather than
   appends, so a backfill can be re-triggered without manual cleanup.
4. For large historical ranges, prefer `airflow dags backfill
   ecommerce_daily_pipeline -s <start> -e <end> --reset-dagruns` over
   toggling `catchup`, since it gives you explicit control over the
   date range and concurrency (`-c`) without touching the DAG's
   scheduled behavior.
5. Guard the freshness check per-date rather than "today only" during
   a backfill, so each historical run validates its own
   `execution_date` instead of always checking the current date.

## Quick Start

```bash
# 1. Clone / cd into the project
cd 8-data-engineering-pipeline

# 2. Bring up the full stack (Postgres, Redis, Airflow, backend, frontend)
docker-compose up -d

# 3. Watch Airflow initialize (creates the admin user, runs DB migrations)
docker-compose logs -f airflow-init

# 4. Airflow UI:   http://localhost:8080   (admin / admin)
#    Backend API:  http://localhost:8000/docs   (Swagger UI)
#    Frontend:     http://localhost:3000

# 5. Unpause and trigger the DAG manually (it's paused-on-creation by default)
docker-compose exec airflow-webserver airflow dags unpause ecommerce_daily_pipeline
docker-compose exec airflow-webserver airflow dags trigger ecommerce_daily_pipeline

# 6. Watch a specific task's logs
docker-compose exec airflow-webserver airflow tasks logs \
    ecommerce_daily_pipeline dbt_run_marts <execution_date>

# 7. Run dbt directly (outside Airflow) for local iteration
docker-compose exec airflow-webserver bash -c \
    "cd /opt/dbt_project && dbt run --profiles-dir /opt/dbt_project"

# 8. Tear everything down (add -v to also drop the Postgres volume)
docker-compose down
```

## API Endpoints

All routes are defined in `backend/main.py`.

| Method | Path                          | Description                                              |
|--------|--------------------------------|------------------------------------------------------------|
| GET    | `/health`                      | Liveness/readiness probe for Kubernetes                    |
| GET    | `/api/analytics/daily-revenue` | Daily revenue trend. Query param `days` (1–365, default 30) |
| GET    | `/api/analytics/cohorts`       | Monthly cohort retention table (day-7/30/90 retention, LTV) |
| GET    | `/api/analytics/summary`       | KPI snapshot — total orders, revenue, customers, AOV        |
| GET    | `/api/pipeline/last-run`       | Most recent Airflow DAG run status (proxies Airflow REST API) |

## Interview Talking Points

- **Why dbt over hand-rolled ETL scripts:** dbt gives you dependency
  resolution (`ref()`), built-in testing (`dbt test`), and generated
  lineage documentation for free — the alternative is reimplementing
  a mini orchestration + testing framework inside Python scripts. It
  also means transforms are declarative SQL that any analyst can read
  and modify, not imperative code that requires a backend engineer.

- **Why the pipeline fails loudly instead of serving stale data:** the
  `freshness_check` task is a deliberate quality gate — it queries
  the mart for the current execution date and raises rather than
  letting the dashboard silently show yesterday's numbers as if they
  were fresh. This is the difference between a pipeline that's
  "done" and one that's production-ready.

- **Why idempotency matters more than "at-least-once" delivery here:**
  because every dbt model recomputes from source tables rather than
  incrementally mutating state, retries (task-level, from Airflow's
  retry policy) and reruns (manual, from a backfill) are both safe by
  construction — there's no risk of double-counting revenue from a
  retried task, which is the failure mode that sinks most hand-rolled
  pipelines.

- **Where this architecture would need to change at real scale:** a
  single Postgres instance and `LocalExecutor` are fine for a
  demo-scale daily batch job, but past a few million rows per day
  this would move to a columnar warehouse (BigQuery/Snowflake/
  Redshift), Airflow's `CeleryExecutor`/`KubernetesExecutor` for
  distributed task execution, and incremental (not full-refresh) dbt
  models to avoid re-scanning the entire history on every run.

## Known Gotcha

`DataWarehouseDashboard.jsx` reads its API base URL via
`import.meta.env.VITE_API_BASE_URL`, which is Vite's env convention.
This project's frontend build uses Create React App (`react-scripts`),
which instead inlines `process.env.REACT_APP_*` variables at build
time and does not populate `import.meta.env`. In practice this means
the dashboard silently falls back to its `http://localhost:8000`
default rather than reading the `VITE_API_BASE_URL` set in
`docker-compose.yml`. The Dockerfile here exposes a
`REACT_APP_API_BASE_URL` build arg for the CRA-correct path — to fully
resolve the mismatch, either migrate the frontend build tooling to
Vite, or update the dashboard component to read
`process.env.REACT_APP_API_BASE_URL` instead.
