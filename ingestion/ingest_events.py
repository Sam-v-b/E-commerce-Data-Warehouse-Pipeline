"""
ingest_events.py — Synthetic e-commerce event generator & loader.

Generates 1 000 random records per event type and bulk-inserts them into
the raw schema tables: raw.orders, raw.page_views, raw.users.

Can be executed directly:
    python ingest_events.py

Or triggered by Airflow via BashOperator / PythonOperator.
Environment variables override defaults (see Config class).
"""

from __future__ import annotations

import logging
import os
import random
import string
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg2
from psycopg2.extras import execute_values

# ─────────────────────────────────────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger("ingest_events")

RECORDS_PER_TYPE = int(os.getenv("INGEST_RECORDS_PER_TYPE", "1000"))

DB_CONFIG = {
    "host": os.getenv("WAREHOUSE_DB_HOST", "localhost"),
    "port": int(os.getenv("WAREHOUSE_DB_PORT", "5432")),
    "dbname": os.getenv("WAREHOUSE_DB_NAME", "warehouse"),
    "user": os.getenv("WAREHOUSE_DB_USER", "warehouse"),
    "password": os.getenv("WAREHOUSE_DB_PASSWORD", "warehouse"),
}

# ─────────────────────────────────────────────────────────────────────────────
# DDL — idempotent schema / table creation
# ─────────────────────────────────────────────────────────────────────────────

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.users (
    event_id        UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID        NOT NULL,
    email           TEXT        NOT NULL,
    username        TEXT        NOT NULL,
    country         TEXT        NOT NULL,
    signup_channel  TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    raw_payload     JSONB
);

CREATE TABLE IF NOT EXISTS raw.orders (
    event_id        UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id        UUID        NOT NULL,
    user_id         UUID        NOT NULL,
    product_id      TEXT        NOT NULL,
    product_name    TEXT        NOT NULL,
    category        TEXT        NOT NULL,
    quantity        INT         NOT NULL,
    unit_price      NUMERIC(12,2) NOT NULL,
    discount_pct    NUMERIC(5,2)  NOT NULL DEFAULT 0,
    status          TEXT        NOT NULL,
    ordered_at      TIMESTAMPTZ NOT NULL,
    raw_payload     JSONB
);

CREATE TABLE IF NOT EXISTS raw.page_views (
    event_id        UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    session_id      UUID        NOT NULL,
    user_id         UUID,
    page            TEXT        NOT NULL,
    referrer        TEXT,
    device_type     TEXT        NOT NULL,
    country         TEXT        NOT NULL,
    viewed_at       TIMESTAMPTZ NOT NULL,
    duration_ms     INT         NOT NULL,
    raw_payload     JSONB
);
"""

# ─────────────────────────────────────────────────────────────────────────────
# Synthetic data factories
# ─────────────────────────────────────────────────────────────────────────────

COUNTRIES = ["US", "GB", "DE", "FR", "CA", "AU", "BR", "IN", "JP", "MX"]
CHANNELS = ["organic", "paid_search", "referral", "social", "email", "direct"]
CATEGORIES = ["electronics", "clothing", "home_garden", "sports", "books", "beauty"]
STATUSES = ["pending", "processing", "shipped", "delivered", "cancelled", "refunded"]
DEVICE_TYPES = ["desktop", "mobile", "tablet"]
PAGES = [
    "/",
    "/products",
    "/products/{id}",
    "/cart",
    "/checkout",
    "/account",
    "/orders",
    "/search",
]
PRODUCT_NAMES = [
    "Wireless Headphones",
    "Smart Watch",
    "Running Shoes",
    "Coffee Maker",
    "Yoga Mat",
    "Gaming Mouse",
    "Laptop Stand",
    "Kindle Reader",
    "Water Bottle",
    "Desk Lamp",
    "Bluetooth Speaker",
    "Mechanical Keyboard",
]


def _rand_id() -> str:
    return str(uuid.uuid4())


def _rand_past_dt(days: int = 90) -> datetime:
    delta = random.randint(0, days * 24 * 60 * 60)
    return datetime.now(timezone.utc) - timedelta(seconds=delta)


def _rand_email(username: str) -> str:
    domains = ["gmail.com", "yahoo.com", "outlook.com", "company.io", "example.net"]
    return f"{username}@{random.choice(domains)}"


def _rand_username() -> str:
    adj = ["happy", "fast", "cool", "bright", "calm", "bold"]
    noun = ["fox", "tiger", "eagle", "wolf", "bear", "hawk"]
    suffix = random.randint(10, 9999)
    return f"{random.choice(adj)}_{random.choice(noun)}_{suffix}"


# ─────────────────────────────────────────────────────────────────────────────
# Row generators
# ─────────────────────────────────────────────────────────────────────────────

# We keep a pool of user_ids so orders/page_views can reference real users.
_user_pool: list[str] = []


def generate_users(n: int) -> list[tuple[Any, ...]]:
    rows = []
    for _ in range(n):
        user_id = _rand_id()
        _user_pool.append(user_id)
        username = _rand_username()
        row = (
            _rand_id(),          # event_id
            user_id,
            _rand_email(username),
            username,
            random.choice(COUNTRIES),
            random.choice(CHANNELS),
            _rand_past_dt(180),  # created_at
            None,                # raw_payload (populated below)
        )
        rows.append(row)
    return rows


def generate_orders(n: int) -> list[tuple[Any, ...]]:
    rows = []
    # Seed some anonymous orders too
    pool = _user_pool if _user_pool else [_rand_id() for _ in range(n)]

    for _ in range(n):
        product = random.choice(PRODUCT_NAMES)
        unit_price = round(random.uniform(5.0, 499.99), 2)
        qty = random.randint(1, 5)
        discount = round(random.choice([0, 0, 0, 5, 10, 15, 20]), 2)
        row = (
            _rand_id(),                      # event_id
            _rand_id(),                      # order_id
            random.choice(pool),             # user_id
            f"SKU-{random.randint(1000, 9999)}",  # product_id
            product,
            random.choice(CATEGORIES),
            qty,
            unit_price,
            discount,
            random.choice(STATUSES),
            _rand_past_dt(90),               # ordered_at
            None,                            # raw_payload
        )
        rows.append(row)
    return rows


def generate_page_views(n: int) -> list[tuple[Any, ...]]:
    rows = []
    pool = _user_pool if _user_pool else [None]

    for _ in range(n):
        # 30 % anonymous visitors
        user_id = random.choice(pool) if random.random() > 0.3 else None
        page = random.choice(PAGES)
        if "{id}" in page:
            page = page.format(id=random.randint(100, 9999))

        row = (
            _rand_id(),                      # event_id
            _rand_id(),                      # session_id
            user_id,
            page,
            random.choice([None, "google.com", "facebook.com", "twitter.com", "email"]),
            random.choice(DEVICE_TYPES),
            random.choice(COUNTRIES),
            _rand_past_dt(30),               # viewed_at
            random.randint(500, 120_000),    # duration_ms
            None,                            # raw_payload
        )
        rows.append(row)
    return rows


# ─────────────────────────────────────────────────────────────────────────────
# Database helpers
# ─────────────────────────────────────────────────────────────────────────────

def get_connection() -> psycopg2.extensions.connection:
    logger.info(
        "Connecting to %(dbname)s on %(host)s:%(port)s as %(user)s", DB_CONFIG
    )
    return psycopg2.connect(**DB_CONFIG)


def ensure_schema(conn: psycopg2.extensions.connection) -> None:
    logger.info("Ensuring raw schema and tables exist …")
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def bulk_insert(
    conn: psycopg2.extensions.connection,
    table: str,
    rows: list[tuple[Any, ...]],
) -> int:
    if not rows:
        return 0

    sql_map = {
        "raw.users": """
            INSERT INTO raw.users
                (event_id, user_id, email, username, country, signup_channel,
                 created_at, raw_payload)
            VALUES %s
            ON CONFLICT (event_id) DO NOTHING
        """,
        "raw.orders": """
            INSERT INTO raw.orders
                (event_id, order_id, user_id, product_id, product_name,
                 category, quantity, unit_price, discount_pct, status,
                 ordered_at, raw_payload)
            VALUES %s
            ON CONFLICT (event_id) DO NOTHING
        """,
        "raw.page_views": """
            INSERT INTO raw.page_views
                (event_id, session_id, user_id, page, referrer,
                 device_type, country, viewed_at, duration_ms, raw_payload)
            VALUES %s
            ON CONFLICT (event_id) DO NOTHING
        """,
    }

    sql = sql_map[table]
    with conn.cursor() as cur:
        execute_values(cur, sql, rows, page_size=500)
    conn.commit()
    logger.info("Inserted %d rows into %s", len(rows), table)
    return len(rows)


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def run_ingestion(n: int = RECORDS_PER_TYPE) -> dict[str, int]:
    """
    Main ingestion routine.
    Returns a summary dict of rows inserted per table.
    """
    logger.info("Starting ingestion — %d records per event type", n)
    conn = get_connection()
    try:
        ensure_schema(conn)

        # Order matters: users first so we can reference their IDs.
        user_rows = generate_users(n)
        order_rows = generate_orders(n)
        pv_rows = generate_page_views(n)

        summary = {
            "raw.users": bulk_insert(conn, "raw.users", user_rows),
            "raw.orders": bulk_insert(conn, "raw.orders", order_rows),
            "raw.page_views": bulk_insert(conn, "raw.page_views", pv_rows),
        }

        total = sum(summary.values())
        logger.info("Ingestion complete — %d total rows written: %s", total, summary)
        return summary
    finally:
        conn.close()


if __name__ == "__main__":
    result = run_ingestion()
    print(result)
