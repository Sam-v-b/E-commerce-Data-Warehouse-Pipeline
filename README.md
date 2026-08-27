# 🏗 E-commerce Data Engineering Pipeline

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat&logo=python&logoColor=white)](https://python.org)
[![Airflow](https://img.shields.io/badge/Airflow-2.8.0-017CEE?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org)
[![dbt](https://img.shields.io/badge/dbt-1.7.0-FF694B?style=flat&logo=dbt&logoColor=white)](https://docs.getdbt.com)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.111-009688?style=flat&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791?style=flat&logo=postgresql&logoColor=white)](https://postgresql.org)
[![React](https://img.shields.io/badge/React-18-61DAFB?style=flat&logo=react&logoColor=black)](https://react.dev)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat&logo=docker&logoColor=white)](https://docs.docker.com/compose)

A production-grade **batch data engineering pipeline** built with Apache Airflow 2.8, dbt-postgres 1.7, FastAPI, and React 18. Synthetic e-commerce events are ingested into a raw PostgreSQL schema, transformed through dbt staging views and mart tables (revenue + cohort retention), quality-gated, and surfaced via a FastAPI analytics API with a React dashboard showing KPI tiles, an SVG revenue line chart, and a cohort retention heatmap.

---

## ✨ Features

| Feature | Detail |
|---|---|
| **Airflow DAG** | Daily at 02:00 UTC, `max_active_runs=1`, 60-min SLA |
| **Exponential Retry** | 3 retries, 5-min base delay, max 30-min cap |
| **XCom ingestion summary** | Row counts pushed by `ingest_raw_data`, pulled by `notify_complete` |
| **dbt Staging Layer** | Views: deduplicate, cast, validate, derive revenue flags |
| **dbt Mart Layer** | Tables: `daily_revenue` + `user_cohorts` (pre-computed, query-fast) |
| **Incremental-ready** | `daily_revenue` ships commented incremental config for scale-out |
| **Data Freshness Gate** | `freshness_check` raises `AirflowException` if mart is empty |
| **Slack Notification** | `notify_complete` posts pipeline stats via webhook |
| **FastAPI Analytics API** | Daily revenue trend, cohort retention, KPI summary, Airflow run status |
| **React Dashboard** | SVG line chart, cohort heatmap (colour-coded), pipeline status badge |
| **Idempotent Ingestion** | `ON CONFLICT (event_id) DO NOTHING` for at-least-once delivery safety |

---

## 🛠 Tech Stack

### Orchestration & Transformation

| Technology | Version | Role |
|---|---|---|
| Apache Airflow | 2.8.0 | DAG orchestration, scheduling, retry, alerting |
| dbt-postgres | 1.7.0 | SQL transformations — staging views + mart tables |
| LocalExecutor | — | Single-node parallel task execution |

### Backend

| Technology | Version | Role |
|---|---|---|
| FastAPI | 0.111.0 | Analytics REST API |
| psycopg2-binary | 2.9.9 | PostgreSQL driver |
| httpx | 0.27.0 | Async Airflow REST API proxy |
| Pydantic | 2.7.1 | Response model validation |

### Infrastructure

| Service | Image | Role |
|---|---|---|
| PostgreSQL | postgres:16 | Raw schema + warehouse (staging + marts) + Airflow metadata |
| Redis | redis:7-alpine | Airflow Celery broker / result backend |
| nginx | nginx:1.25-alpine | React SPA static file server |

---

## 🏗 System Architecture

```mermaid
flowchart TD
    SCHED["Airflow Scheduler\n02:00 UTC daily"] -->|triggers| DAG["ecommerce_daily_pipeline\nDAG"]

    DAG --> ING["ingest_raw_data\nPythonOperator"]
    ING -->|bulk INSERT 1000 rows each| PG_RAW[("PostgreSQL\nraw.orders\nraw.users\nraw.page_views")]
    ING -->|XCom push row counts| DBT_STG

    DAG --> DBT_STG["dbt_run_staging\nBashOperator\ndbt run --select staging"]
    DBT_STG -->|CREATE VIEW| PG_STG[("PostgreSQL\nstaging.stg_orders\nstaging.stg_users")]

    DBT_STG --> DBT_MART["dbt_run_marts\nBashOperator\ndbt run --select marts"]
    DBT_MART -->|CREATE TABLE| PG_MART[("PostgreSQL\nmarats.daily_revenue\nmarats.user_cohorts")]

    DBT_MART --> DBT_TEST["dbt_test_marts\nBashOperator\ndbt test --select marts"]
    DBT_TEST --> FG["freshness_check\nPythonOperator\nAirflowException if empty"]
    FG --> NOTIFY["notify_complete\nSlack webhook\n+ XCom pull summary"]

    BE["FastAPI Backend\n:8000"] -->|SELECT| PG_MART
    BE -->|GET /api/v1/dags/.../dagRuns| AF_API["Airflow REST API\n:8080"]

    FE["React 18\n:3000"] -->|REST| BE
```

---

## 🔄 DAG Task Graph

```mermaid
flowchart LR
    A["ingest_raw_data\nPythonOperator\n3× retry exp backoff"] --> B["dbt_run_staging\nBashOperator\nMaterialise views"]
    B --> C["dbt_run_marts\nBashOperator\nMaterialise tables"]
    C --> D["dbt_test_marts\nBashOperator\ndbt test"]
    D --> E["freshness_check\nPythonOperator\nQuality gate"]
    E --> F["notify_complete\nPythonOperator\nSlack + XCom"]
```

---

## 🗄 Data Warehouse Layers

```mermaid
flowchart TD
    subgraph RAW["raw schema — as-landed"]
        RO["raw.orders\nevent_id UUID PK\norder_id, user_id\nunit_price, quantity\ndiscount_pct, status\nordered_at TIMESTAMPTZ\nraw_payload JSONB"]
        RU["raw.users\nevent_id UUID PK\nuser_id, email\ncountry, signup_channel\ncreated_at TIMESTAMPTZ\nraw_payload JSONB"]
        RPV["raw.page_views\nevent_id UUID PK\nsession_id, user_id\npage, referrer\ndevice_type, viewed_at\nduration_ms"]
    end

    subgraph STAGING["staging schema — views"]
        SO["stg_orders\nDEDUP on order_id\ngross_revenue, net_revenue\nis_completed, is_cancelled\norder_date, order_week\norder_month"]
        SU["stg_users\nDEDUP on user_id earliest\nis_valid_email\ncountry_code, signup_month\nsigned_up_at"]
    end

    subgraph MARTS["marts schema — tables"]
        DR["daily_revenue\nGrain: order_date\ntotal_gross/net_revenue\norder_count, units_sold\navg_order_value\ncompletion_rate_pct\ncumulative window cols"]
        UC["user_cohorts\nGrain: signup_month\ncohort_size\nretained_day_7/30/90\nretention_pct_7/30/90\nrevenue_ltv_30\navg_ltv_30_per_user"]
    end

    RO --> SO
    RU --> SU
    SO --> DR
    SO --> UC
    SU --> UC
```

---

## 🔢 dbt Transformation Logic

### `stg_orders` — key transformations

```mermaid
flowchart LR
    S["raw.orders"] --> D["DISTINCT ON order_id\norder by event_id DESC\n(dedup at-least-once)"]
    D --> R["Cast + rename\ngross_revenue = unit_price × qty\nnet_revenue = gross × 1 - disc/100\nis_completed = status IN shipped/delivered\nis_cancelled = status IN cancelled/refunded\norder_date, order_week, order_month"]
    R --> V["Validated\nNULL key filter\nquantity > 0\nunit_price > 0"]
```

### `user_cohorts` — retention calculation

```mermaid
flowchart TD
    U["stg_users\nuser_id, signup_month\nsigned_up_at"] --> FO["first_orders\nmin ordered_at per user_id"]
    FO --> UF["user_with_first_order\ndays_to_first_order = extract epoch / 86400"]
    UF --> CA["cohort_aggregates\ncount filter days_to_first_order <= 7/30/90\npercentile_cont(0.5) median"]
    U --> LTV["user_ltv_30\nSUM net_revenue WHERE ordered_at BETWEEN signup AND +30d"]
    CA --> FINAL["user_cohorts mart\nretention_pct_N = retained_N / cohort_size × 100\nrevenue_ltv_30, avg_ltv_30_per_user"]
    LTV --> FINAL
```

---

## 📡 API Reference

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness probe |
| `GET` | `/api/analytics/daily-revenue?days=30` | Revenue trend (last N days, max 365) |
| `GET` | `/api/analytics/cohorts` | Monthly cohort retention table |
| `GET` | `/api/analytics/summary` | KPI snapshot — all-time totals |
| `GET` | `/api/pipeline/last-run` | Most recent Airflow DAG run status |

### GET `/api/analytics/daily-revenue` — Response

```json
[
  {
    "order_date": "2024-07-15",
    "total_gross_revenue": 48320.50,
    "total_net_revenue": 43180.00,
    "total_discount_amount": 5140.50,
    "order_count": 312,
    "completed_orders": 278,
    "cancelled_orders": 34,
    "units_sold": 489,
    "unique_customers": 245,
    "avg_order_value": 155.32,
    "completion_rate_pct": 89.10,
    "cumulative_net_revenue": 1204580.00,
    "cumulative_orders": 8921
  }
]
```

### GET `/api/analytics/cohorts` — Response

```json
[
  {
    "signup_month": "2024-05-01",
    "cohort_size": 1024,
    "retained_day_7": 312,
    "retained_day_30": 489,
    "retained_day_90": 601,
    "retention_pct_7": 30.47,
    "retention_pct_30": 47.75,
    "retention_pct_90": 58.69,
    "avg_days_to_first_order": 12.4,
    "median_days_to_first_order": 7.0,
    "revenue_ltv_30": 58420.00,
    "avg_ltv_30_per_user": 57.05
  }
]
```

### GET `/api/pipeline/last-run` — Response

```json
{
  "dag_id": "ecommerce_daily_pipeline",
  "dag_run_id": "scheduled__2024-08-01T02:00:00+00:00",
  "state": "success",
  "start_date": "2024-08-01T02:00:03.123Z",
  "end_date": "2024-08-01T02:14:47.891Z",
  "logical_date": "2024-08-01T02:00:00Z",
  "data_interval_start": "2024-07-31T02:00:00Z",
  "data_interval_end": "2024-08-01T02:00:00Z"
}
```

---

## 📁 Project Structure

```
data-engineering-pipeline/
├── docker-compose.yml               # postgres + redis + airflow + backend + frontend
│
├── airflow/
│   └── dags/
│       └── ecommerce_pipeline_dag.py  # 6-task DAG: ingest → staging → marts → test → freshness → notify
│
├── ingestion/
│   └── ingest_events.py             # Synthetic data gen + bulk INSERT (psycopg2 execute_values)
│
├── dbt_project/
│   ├── dbt_project.yml              # Project config, materialisation defaults
│   └── models/
│       ├── staging/
│       │   ├── sources.yml          # raw schema source declarations
│       │   ├── stg_orders.sql       # Dedup, cast, revenue derivation, validation
│       │   └── stg_users.sql        # Dedup, email validation, signup_month
│       └── marts/
│           ├── daily_revenue.sql    # Grain=day, cumulative window functions, incremental-ready
│           └── user_cohorts.sql     # Grain=signup_month, day-7/30/90 retention, LTV
│
├── backend/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py                      # FastAPI: /daily-revenue, /cohorts, /summary, /pipeline/last-run
│
└── frontend/
    ├── Dockerfile
    ├── nginx.conf
    ├── package.json                 # React 18 + Vite
    └── src/
        └── components/
            └── DataWarehouseDashboard.jsx  # KpiTile, LineChart (SVG), CohortTable, PipelineStatus
```

---

## 🚀 Getting Started

### Prerequisites

- Docker + Docker Compose

### 1. Clone & start

```bash
git clone https://github.com/your-username/data-engineering-pipeline.git
cd data-engineering-pipeline
docker compose up --build
```

Services start in order: PostgreSQL (health-checked) → Redis → Airflow Init → Airflow Webserver + Scheduler → Backend → Frontend.

### 2. Open the UIs

```
http://localhost:3000   # React analytics dashboard
http://localhost:8080   # Airflow webserver (admin / admin)
http://localhost:8000   # FastAPI docs (/docs)
```

### 3. Trigger the pipeline manually

```bash
# Via Airflow UI: DAGs → ecommerce_daily_pipeline → ▶ Trigger DAG
# Or via CLI:
docker exec airflow-webserver airflow dags trigger ecommerce_daily_pipeline
```

### 4. Run ingestion independently

```bash
docker exec pipeline-backend python /opt/ingestion/ingest_events.py
# Or with custom record count:
INGEST_RECORDS_PER_TYPE=5000 docker exec pipeline-backend python /opt/ingestion/ingest_events.py
```

### 5. Run dbt manually

```bash
docker exec airflow-scheduler bash -c "cd /opt/dbt_project && dbt run --profiles-dir /opt/dbt_project"
docker exec airflow-scheduler bash -c "cd /opt/dbt_project && dbt test --profiles-dir /opt/dbt_project"
```

---

## ⚙️ Configuration

| Variable | Default | Description |
|---|---|---|
| `INGEST_RECORDS_PER_TYPE` | `1000` | Rows generated per event type per run |
| `WAREHOUSE_DB_HOST` | `postgres` | PostgreSQL host for dbt + ingestion |
| `WAREHOUSE_DB_NAME` | `warehouse` | Target database |
| `AIRFLOW_BASE_URL` | `http://airflow-webserver:8080` | Airflow REST API base URL |
| `AIRFLOW_USER` / `AIRFLOW_PASSWORD` | `admin` / `admin` | Airflow API credentials |
| `SLACK_WEBHOOK_URL` | *(unset)* | Optional Slack webhook for pipeline notifications |
| `ALERT_EMAIL` | `data-alerts@company.io` | Email for Airflow failure alerts |
| `DBT_PROJECT_DIR` | `/opt/dbt_project` | dbt project root inside Airflow container |

---

## 💡 Key Engineering Concepts

**DAG design: `max_active_runs=1` + `catchup=False`** — Setting `max_active_runs=1` prevents two pipeline runs from executing concurrently and clobbering the mart tables mid-build. `catchup=False` means that deploying the DAG on a Monday doesn't trigger a backfill for every missed day since `start_date` — the first run processes today's window only. These two settings are essential for any pipeline writing to a shared mutable target.

**dbt layered architecture** — Staging models are `view` materialisations: they run no storage and always reflect the latest raw data. Mart models are `table` materialisations: dbt rebuilds them fully on each run, which is safe for data correctness and fast for the API to query. The `daily_revenue` model ships a commented-out `incremental` config with a 3-day late-arrival window — when the table grows beyond ~100k rows/day, switching to incremental avoids full rebuilds while still catching late events.

**Idempotent ingestion with `ON CONFLICT DO NOTHING`** — The ingestion script uses `psycopg2.extras.execute_values` for bulk inserts with `page_size=500`. Every insert uses `ON CONFLICT (event_id) DO NOTHING`, making the ingestion step idempotent: if Airflow retries a failed `ingest_raw_data` task, duplicate rows are silently skipped rather than raising an integrity error or doubling revenue counts in the mart.

**Data freshness gate** — The `freshness_check` PythonOperator queries `marts.daily_revenue` after dbt runs and raises `AirflowException` if no rows exist for today's execution date. This is a lightweight but effective quality gate: it fails the DAG visibly in the Airflow UI before downstream consumers read stale data, and the `trigger_rule="all_success"` on `notify_complete` ensures Slack notifications are only sent for fully successful runs.

**Cohort retention with `percentile_cont`** — The `user_cohorts` mart uses PostgreSQL's `percentile_cont(0.5) WITHIN GROUP` ordered-set aggregate (median) instead of `AVG` for days-to-first-order. A small number of users who convert months after signing up can heavily skew the arithmetic mean, making the metric look worse than the typical experience. The median is a more honest signal for product and marketing teams tracking onboarding performance.
