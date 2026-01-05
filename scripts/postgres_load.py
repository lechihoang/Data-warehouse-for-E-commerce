"""Load step for the data warehouse.

Reads the Parquet files produced by the Spark ``Transform`` step and
writes the result into the ``dwh`` schema of PostgreSQL using SCD Type 1
(overwrite). BI indexes are created on the larger fact tables to keep
dashboard queries responsive.
"""
import logging
import os

import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import create_engine, text

PARQUET_DIR = "/opt/airflow/data/processed"

DB_HOST = "postgres"
DB_PORT = 5432
DB_NAME = "airflow"
DB_USER = "airflow"
DB_PASSWORD = "airflow"
DB_CONNECTION_URI = (
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}/{DB_NAME}"
)

FACT_INDEXES: dict[str, list[str]] = {
    "fact_order_items": [
        "CREATE INDEX IF NOT EXISTS idx_fact_items_order_id ON dwh.fact_order_items(order_id);",
        "CREATE INDEX IF NOT EXISTS idx_fact_items_product_id ON dwh.fact_order_items(product_id);",
        "CREATE INDEX IF NOT EXISTS idx_fact_items_customer_id ON dwh.fact_order_items(customer_id);",
    ],
    "fact_payments": [
        "CREATE INDEX IF NOT EXISTS idx_fact_payments_order_id ON dwh.fact_payments(order_id);",
        "CREATE INDEX IF NOT EXISTS idx_fact_payments_customer_id ON dwh.fact_payments(customer_id);",
    ],
    "fact_orders": [
        "CREATE INDEX IF NOT EXISTS idx_fact_orders_order_id ON dwh.fact_orders(order_id);",
        "CREATE INDEX IF NOT EXISTS idx_fact_orders_customer_id ON dwh.fact_orders(customer_id);",
    ],
}


def get_engine():
    return create_engine(DB_CONNECTION_URI)


def load_table(table_name: str, pk: str) -> None:
    """Load a Parquet medium into ``dwh.<table_name>`` using SCD Type 1.

    Args:
        table_name: Destination table name inside the ``dwh`` schema.
        pk: Comma-separated list of primary-key columns (used here for
            documentation; the overwrite strategy does not need them to
            perform the load).
    """
    del pk  # unused; kept for API compatibility with the DAG definition

    parquet_path = f"{PARQUET_DIR}/{table_name}"
    if not os.path.exists(parquet_path):
        raise FileNotFoundError(
            f"Parquet directory not found: {parquet_path}. "
            "Make sure the Transform step ran successfully before loading."
        )

    table = pq.read_table(parquet_path)
    df = table.to_pandas()
    engine = get_engine()

    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS dwh;"))
        # SCD Type 1: drop the existing table to mirror Spark's mode='overwrite'.
        conn.execute(text(f"DROP TABLE IF EXISTS dwh.{table_name} CASCADE;"))

    df.to_sql(
        table_name,
        engine,
        schema="dwh",
        if_exists="replace",
        index=False,
    )

    with engine.begin() as conn:
        for ddl in FACT_INDEXES.get(table_name, []):
            conn.execute(text(ddl))

    logging.info("Loaded %d rows from %s into dwh.%s (SCD Type 1).", len(df), parquet_path, table_name)
