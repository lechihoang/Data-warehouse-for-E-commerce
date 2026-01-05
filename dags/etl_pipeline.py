"""DAG that orchestrates the Olist data warehouse pipeline.

The pipeline runs in three well-defined stages:

1. ``Extract``  — pulls the raw Kaggle dataset onto local disk.
2. ``Transform`` — runs nine PySpark jobs that read the CSVs and write a
   Parquet medium for each dimension and fact table.
3. ``Load`` — runs nine Python tasks that read each Parquet medium and
   load the data into the ``dwh`` schema of PostgreSQL (SCD Type 1).

Each stage depends on the previous one, while tasks within a stage run
in parallel to minimise wall-clock time.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

from scripts.postgres_load import load_table


SPARK_JOB_NAMES = (
    "transform_dim_customers",
    "transform_dim_products",
    "transform_dim_sellers",
    "transform_dim_geolocation",
    "transform_dim_dates",
    "transform_fact_payments",
    "transform_fact_order_items",
    "transform_fact_order_reviews",
    "transform_fact_orders",
)

LOAD_TABLE_SPECS = {
    "dim_customers": "customer_id",
    "dim_products": "product_id",
    "dim_sellers": "seller_id",
    "dim_geolocation": "geolocation_zip_code_prefix",
    "dim_dates": "full_date",
    "fact_payments": "order_id, payment_sequential",
    "fact_order_items": "order_id, order_item_id",
    "fact_order_reviews": "review_id",
    "fact_orders": "order_id",
}

SPARK_JOB_PATH = "/opt/airflow/spark_jobs"
EXTRACT_SCRIPT_PATH = "/opt/airflow/scripts/extract_data.sh"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2023, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="etl_pipeline",
    default_args=default_args,
    description="ETL pipeline for the Olist data warehouse (CSV -> Spark -> Parquet -> Postgres dwh).",
    schedule_interval=timedelta(days=1),
    catchup=False,
) as dag:
    with TaskGroup(group_id="Extract") as extract_group:
        BashOperator(
            task_id="download_from_kaggle",
            bash_command=f"bash {EXTRACT_SCRIPT_PATH} ",
        )

    with TaskGroup(group_id="Transform") as transform_group:
        for job_name in SPARK_JOB_NAMES:
            BashOperator(
                task_id=job_name,
                bash_command=f"python {SPARK_JOB_PATH}/{job_name}.py ",
            )

    with TaskGroup(group_id="Load") as load_group:
        for table_name, pk in LOAD_TABLE_SPECS.items():
            PythonOperator(
                task_id=f"load_{table_name}",
                python_callable=load_table,
                op_kwargs={"table_name": table_name, "pk": pk},
            )

    extract_group >> transform_group >> load_group
