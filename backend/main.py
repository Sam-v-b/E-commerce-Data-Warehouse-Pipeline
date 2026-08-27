"""
backend/main.py — FastAPI analytics service.

Exposes pre-computed mart data from PostgreSQL and Airflow run metadata.

Routes
──────
  GET /api/analytics/daily-revenue?days=30   Revenue trend (last N days)
  GET /api/analytics/cohorts                 Monthly cohort retention table
  GET /api/analytics/summary                 KPI snapshot (totals)
  GET /api/pipeline/last-run                 Most recent Airflow DAG run status
  GET /health                                Liveness probe
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import Any, Optional

import httpx
import psycopg2
import psycopg2.extras
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

# ─────────────────────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("pipeline.backend")

# ─────────────────────────────────────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────────────────────────────────────

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "warehouse"),
    "user": os.getenv("DB_USER", "warehouse"),
    "password": os.getenv("DB_PASSWORD", "warehouse"),
}

AIRFLOW_BASE_URL = os.getenv("AIRFLOW_BASE_URL", "http://localhost:8080")
AIRFLOW_USER = os.getenv("AIRFLOW_USER", "admin")
AIRFLOW_PASSWORD = os.getenv("AIRFLOW_PASSWORD", "admin")
DAG_ID = "ecommerce_daily_pipeline"

# ─────────────────────────────────────────────────────────────────────────────
# Database helpers
# ─────────────────────────────────────────────────────────────────────────────

def get_conn() -> psycopg2.extensions.connection:
    return psycopg2.connect(**DB_CONFIG)


def query_rows(sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    """Execute a read query and return list of dicts."""
    conn = get_conn()
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()


def query_one(sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = query_rows(sql, params)
    return rows[0] if rows else None


# ─────────────────────────────────────────────────────────────────────────────
# Pydantic response models
# ─────────────────────────────────────────────────────────────────────────────

class DailyRevenueRow(BaseModel):
    order_date: date
    total_gross_revenue: float
    total_net_revenue: float
    total_discount_amount: float
    order_count: int
    completed_orders: int
    cancelled_orders: int
    units_sold: int
    unique_customers: int
    avg_order_value: Optional[float]
    completion_rate_pct: Optional[float]
    cumulative_net_revenue: float
    cumulative_orders: int


class CohortRow(BaseModel):
    signup_month: date
    cohort_size: int
    retained_day_7: int
    retained_day_30: int
    retained_day_90: int
    retention_pct_7: Optional[float]
    retention_pct_30: Optional[float]
    retention_pct_90: Optional[float]
    avg_days_to_first_order: Optional[float]
    median_days_to_first_order: Optional[float]
    revenue_ltv_30: Optional[float]
    avg_ltv_30_per_user: Optional[float]


class SummaryResponse(BaseModel):
    total_orders: int
    total_net_revenue: float
    total_gross_revenue: float
    unique_customers: int
    completed_orders: int
    cancelled_orders: int
    avg_order_value: Optional[float]
    total_users: int
    as_of: datetime = Field(default_factory=datetime.utcnow)


class PipelineRunResponse(BaseModel):
    dag_id: str
    dag_run_id: str
    state: str
    start_date: Optional[str]
    end_date: Optional[str]
    logical_date: Optional[str]
    data_interval_start: Optional[str]
    data_interval_end: Optional[str]
    note: Optional[str] = None


# ─────────────────────────────────────────────────────────────────────────────
# Application lifespan
# ─────────────────────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Backend starting — checking DB connectivity …")
    try:
        conn = get_conn()
        conn.close()
        logger.info("DB connection OK.")
    except Exception as exc:
        logger.error("DB connection FAILED on startup: %s", exc)
    yield
    logger.info("Backend shutting down.")


# ─────────────────────────────────────────────────────────────────────────────
# FastAPI app
# ─────────────────────────────────────────────────────────────────────────────

app = FastAPI(
    title="E-commerce Data Warehouse API",
    description="Analytics API backed by dbt marts on PostgreSQL.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],           # Tighten in production
    allow_credentials=True,
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ─────────────────────────────────────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["ops"])
def health() -> dict:
    """Kubernetes liveness / readiness probe."""
    return {"status": "ok", "timestamp": datetime.utcnow().isoformat()}


@app.get(
    "/api/analytics/daily-revenue",
    response_model=list[DailyRevenueRow],
    tags=["analytics"],
    summary="Daily revenue trend",
)
def get_daily_revenue(
    days: int = Query(default=30, ge=1, le=365, description="Lookback window in days"),
) -> list[DailyRevenueRow]:
    """
    Returns one row per calendar day for the last `days` days,
    ordered oldest → newest (suitable for line charts).
    """
    sql = """
        SELECT *
        FROM   marts.daily_revenue
        WHERE  order_date >= current_date - %s::int
        ORDER  BY order_date ASC
    """
    try:
        rows = query_rows(sql, (days,))
    except Exception as exc:
        logger.error("daily-revenue query failed: %s", exc)
        raise HTTPException(status_code=503, detail="Database error") from exc

    return [DailyRevenueRow(**r) for r in rows]


@app.get(
    "/api/analytics/cohorts",
    response_model=list[CohortRow],
    tags=["analytics"],
    summary="Monthly cohort retention analysis",
)
def get_cohorts() -> list[CohortRow]:
    """
    Returns all cohort rows from the marts.user_cohorts table,
    ordered by signup_month ascending.
    """
    sql = "SELECT * FROM marts.user_cohorts ORDER BY signup_month ASC"
    try:
        rows = query_rows(sql)
    except Exception as exc:
        logger.error("cohorts query failed: %s", exc)
        raise HTTPException(status_code=503, detail="Database error") from exc

    return [CohortRow(**r) for r in rows]


@app.get(
    "/api/analytics/summary",
    response_model=SummaryResponse,
    tags=["analytics"],
    summary="KPI snapshot — totals across all time",
)
def get_summary() -> SummaryResponse:
    """
    Aggregates total orders, revenue, and users from the mart tables.
    Cached for 60 s in production via a reverse proxy (nginx / API GW).
    """
    revenue_sql = """
        SELECT
            sum(order_count)            AS total_orders,
            sum(total_net_revenue)      AS total_net_revenue,
            sum(total_gross_revenue)    AS total_gross_revenue,
            sum(unique_customers)       AS unique_customers,
            sum(completed_orders)       AS completed_orders,
            sum(cancelled_orders)       AS cancelled_orders,
            round(
                sum(total_net_revenue) /
                nullif(sum(completed_orders), 0),
                2
            )                           AS avg_order_value
        FROM marts.daily_revenue
    """
    users_sql = "SELECT count(*) AS total_users FROM staging.stg_users"

    try:
        rev = query_one(revenue_sql) or {}
        usr = query_one(users_sql) or {}
    except Exception as exc:
        logger.error("summary query failed: %s", exc)
        raise HTTPException(status_code=503, detail="Database error") from exc

    return SummaryResponse(
        total_orders=int(rev.get("total_orders") or 0),
        total_net_revenue=float(rev.get("total_net_revenue") or 0),
        total_gross_revenue=float(rev.get("total_gross_revenue") or 0),
        unique_customers=int(rev.get("unique_customers") or 0),
        completed_orders=int(rev.get("completed_orders") or 0),
        cancelled_orders=int(rev.get("cancelled_orders") or 0),
        avg_order_value=float(rev["avg_order_value"]) if rev.get("avg_order_value") else None,
        total_users=int(usr.get("total_users") or 0),
    )


@app.get(
    "/api/pipeline/last-run",
    response_model=PipelineRunResponse,
    tags=["pipeline"],
    summary="Most recent Airflow DAG run status",
)
async def get_last_pipeline_run() -> PipelineRunResponse:
    """
    Proxies the Airflow REST API to return the most recent run of the
    ecommerce_daily_pipeline DAG.
    """
    url = (
        f"{AIRFLOW_BASE_URL}/api/v1/dags/{DAG_ID}/dagRuns"
        f"?limit=1&order_by=-start_date"
    )
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(
                url,
                auth=(AIRFLOW_USER, AIRFLOW_PASSWORD),
            )
            resp.raise_for_status()
            data = resp.json()
    except httpx.HTTPStatusError as exc:
        logger.warning("Airflow API returned %s: %s", exc.response.status_code, exc)
        raise HTTPException(
            status_code=502,
            detail=f"Airflow API error: {exc.response.status_code}",
        ) from exc
    except Exception as exc:
        logger.warning("Could not reach Airflow: %s", exc)
        # Return a graceful degraded response so the UI doesn't break.
        return PipelineRunResponse(
            dag_id=DAG_ID,
            dag_run_id="unknown",
            state="unreachable",
            start_date=None,
            end_date=None,
            logical_date=None,
            data_interval_start=None,
            data_interval_end=None,
            note="Airflow API is unavailable",
        )

    runs = data.get("dag_runs", [])
    if not runs:
        raise HTTPException(status_code=404, detail="No DAG runs found")

    run = runs[0]
    return PipelineRunResponse(
        dag_id=run["dag_id"],
        dag_run_id=run["dag_run_id"],
        state=run["state"],
        start_date=run.get("start_date"),
        end_date=run.get("end_date"),
        logical_date=run.get("logical_date"),
        data_interval_start=run.get("data_interval_start"),
        data_interval_end=run.get("data_interval_end"),
    )
