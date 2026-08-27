"""
ecommerce_daily_pipeline — Airflow DAG
=======================================

Schedule: daily at 02:00 UTC.

Task graph
──────────
  ingest_raw_data
        │
        ├── dbt_run_staging
        │         │
        │         └── dbt_run_marts
        │                   │
        │                   └── dbt_test_marts
        │                             │
        │                             └── notify_complete
        │
        └── ingest_page_views   (fan-out — demonstrates parallelism)
              │
              └── dbt_run_staging  (same task, joined)

Simplified linear path shown in production docstring above;
see task dependencies at the bottom for the actual wiring.

Retry policy: 3 retries with 5-minute exponential back-off.
SLA: 60 minutes total pipeline runtime.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.utils.email import send_email

# ─────────────────────────────────────────────────────────────────────────────
# Default arguments (applied to every task unless overridden)
# ─────────────────────────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": [os.getenv("ALERT_EMAIL", "data-alerts@company.io")],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=20),
}

# ─────────────────────────────────────────────────────────────────────────────
# Environment helpers
# ─────────────────────────────────────────────────────────────────────────────

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/dbt_project")
INGESTION_SCRIPT = "/opt/ingestion/ingest_events.py"

# Warehouse DB env vars are inherited from the Airflow container (docker-compose).
DB_ENV = " ".join([
    f"WAREHOUSE_DB_HOST={os.getenv('WAREHOUSE_DB_HOST', 'postgres')}",
    f"WAREHOUSE_DB_PORT={os.getenv('WAREHOUSE_DB_PORT', '5432')}",
    f"WAREHOUSE_DB_NAME={os.getenv('WAREHOUSE_DB_NAME', 'warehouse')}",
    f"WAREHOUSE_DB_USER={os.getenv('WAREHOUSE_DB_USER', 'warehouse')}",
    f"WAREHOUSE_DB_PASSWORD={os.getenv('WAREHOUSE_DB_PASSWORD', 'warehouse')}",
])

# ─────────────────────────────────────────────────────────────────────────────
# Callable functions used by PythonOperator tasks
# ─────────────────────────────────────────────────────────────────────────────

def run_ingestion(**context) -> dict:
    """
    Import and invoke the ingestion module directly (no subprocess overhead).
    Pushes the summary to XCom for downstream tasks.
    """
    import importlib.util, sys

    spec = importlib.util.spec_from_file_location("ingest_events", INGESTION_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    summary = module.run_ingestion(n=int(os.getenv("INGEST_RECORDS_PER_TYPE", "1000")))
    logging.info("Ingestion summary: %s", summary)

    # Push to XCom so notify_complete can include row counts.
    context["ti"].xcom_push(key="ingestion_summary", value=summary)
    return summary


def notify_complete(**context) -> None:
    """
    Send a Slack webhook (or email) with pipeline completion stats.
    Falls back to logging-only if SLACK_WEBHOOK_URL is not set.
    """
    ti = context["ti"]
    dag_run = context["dag_run"]
    summary = ti.xcom_pull(task_ids="ingest_raw_data", key="ingestion_summary") or {}

    message = (
        f":white_check_mark: *ecommerce_daily_pipeline* completed successfully\n"
        f"Run ID: `{dag_run.run_id}`\n"
        f"Execution date: `{context['ds']}`\n"
        f"Rows ingested: `{summary}`"
    )

    slack_url = os.getenv("SLACK_WEBHOOK_URL")
    if slack_url:
        try:
            resp = requests.post(
                slack_url,
                json={"text": message},
                timeout=10,
            )
            resp.raise_for_status()
            logging.info("Slack notification sent.")
        except Exception as exc:  # noqa: BLE001
            logging.warning("Slack notification failed (non-fatal): %s", exc)
    else:
        logging.info("SLACK_WEBHOOK_URL not set — skipping Slack notification.")
        logging.info(message)


def check_data_freshness(**context) -> None:
    """
    Quality gate: verify that today's data landed in the mart before
    downstream consumers query it.  Raises AirflowException on failure.
    """
    import psycopg2
    from airflow.exceptions import AirflowException

    execution_date = context["ds"]  # YYYY-MM-DD string

    conn = psycopg2.connect(
        host=os.getenv("WAREHOUSE_DB_HOST", "postgres"),
        port=int(os.getenv("WAREHOUSE_DB_PORT", "5432")),
        dbname=os.getenv("WAREHOUSE_DB_NAME", "warehouse"),
        user=os.getenv("WAREHOUSE_DB_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_DB_PASSWORD", "warehouse"),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*)
                FROM   marts.daily_revenue
                WHERE  order_date = %s
                """,
                (execution_date,),
            )
            row_count = cur.fetchone()[0]
    finally:
        conn.close()

    logging.info("Rows in marts.daily_revenue for %s: %d", execution_date, row_count)
    if row_count == 0:
        raise AirflowException(
            f"Data freshness check FAILED: no rows in marts.daily_revenue for {execution_date}. "
            "Check dbt logs."
        )


# ─────────────────────────────────────────────────────────────────────────────
# DAG definition
# ─────────────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="ecommerce_daily_pipeline",
    description=(
        "Daily e-commerce data pipeline: ingest raw events → dbt staging → "
        "dbt marts → quality gate → notify."
    ),
    schedule_interval="0 2 * * *",   # 02:00 UTC every day
    start_date=days_ago(1),
    catchup=False,                   # Do NOT backfill on first deploy
    max_active_runs=1,               # Prevent concurrent runs clobbering the mart
    default_args=DEFAULT_ARGS,
    tags=["ecommerce", "dbt", "daily"],
    doc_md=__doc__,
) as dag:

    # ── Task 1: Ingest raw events ─────────────────────────────────────────────
    ingest_raw_data = PythonOperator(
        task_id="ingest_raw_data",
        python_callable=run_ingestion,
        doc_md=(
            "Generates 1 000 synthetic e-commerce records per event type and "
            "bulk-inserts them into raw.orders, raw.users, raw.page_views."
        ),
    )

    # ── Task 2: dbt — run staging models ─────────────────────────────────────
    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DB_ENV} "
            "dbt run --select staging --profiles-dir /opt/dbt_project --no-partial-parse"
        ),
        doc_md="Materialize all staging views (stg_orders, stg_users).",
    )

    # ── Task 3: dbt — run mart models ────────────────────────────────────────
    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DB_ENV} "
            "dbt run --select marts --profiles-dir /opt/dbt_project --no-partial-parse"
        ),
        doc_md="Build daily_revenue and user_cohorts tables in the marts schema.",
    )

    # ── Task 4: dbt — run tests ───────────────────────────────────────────────
    dbt_test_marts = BashOperator(
        task_id="dbt_test_marts",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DB_ENV} "
            "dbt test --select marts --profiles-dir /opt/dbt_project"
        ),
        doc_md="Run dbt schema + data quality tests against the mart layer.",
    )

    # ── Task 5: Data freshness gate ──────────────────────────────────────────
    freshness_check = PythonOperator(
        task_id="freshness_check",
        python_callable=check_data_freshness,
        doc_md=(
            "Queries marts.daily_revenue to confirm today's rows landed. "
            "Fails the pipeline (AirflowException) if the mart is empty."
        ),
    )

    # ── Task 6: Notify ────────────────────────────────────────────────────────
    notify_complete_task = PythonOperator(
        task_id="notify_complete",
        python_callable=notify_complete,
        trigger_rule="all_success",  # Only notify on full success
        doc_md="Posts a Slack message (or logs) with row counts and run metadata.",
    )

    # ─────────────────────────────────────────────────────────────────────────
    # Task dependencies
    # ─────────────────────────────────────────────────────────────────────────
    #
    #   ingest_raw_data
    #         │
    #    dbt_run_staging
    #         │
    #    dbt_run_marts
    #         │
    #    dbt_test_marts
    #         │
    #    freshness_check
    #         │
    #    notify_complete
    #
    (
        ingest_raw_data
        >> dbt_run_staging
        >> dbt_run_marts
        >> dbt_test_marts
        >> freshness_check
        >> notify_complete_task
    )
