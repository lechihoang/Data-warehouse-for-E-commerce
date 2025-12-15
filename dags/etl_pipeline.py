from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from scripts.extract_to_postgres import extract_and_load_to_staging
from scripts.postgres_load import load_table


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'etl_pipeline',
    default_args=default_args,
    description='Unified ETL process for Olist E-commerce Data Warehouse',
    schedule_interval=timedelta(days=1),
    catchup=False,
) as dag:

    # 1. EXTRACT
    
    with TaskGroup("Extract") as extract_group:
        download_task = BashOperator(
            task_id='download_from_kaggle',
            bash_command='bash /opt/airflow/scripts/extract_data.sh '
        )
        
        extract_to_db_task = PythonOperator(
            task_id='extract_raw_to_postgres_staging',
            python_callable=extract_and_load_to_staging
        )
        
        download_task >> extract_to_db_task

    # 3. TRANSFORM (Nhiều task con chạy song song)
    with TaskGroup("Transform") as transform_group:
        task_dim_customers = BashOperator(
            task_id='transform_dim_customers',
            bash_command='python /opt/airflow/spark_jobs/transform_dim_customers.py '
        )
        
        task_dim_products = BashOperator(
            task_id='transform_dim_products',
            bash_command='python /opt/airflow/spark_jobs/transform_dim_products.py '
        )
        
        task_dim_sellers = BashOperator(
            task_id='transform_dim_sellers',
            bash_command='python /opt/airflow/spark_jobs/transform_dim_sellers.py '
        )
        
        task_dim_geolocation = BashOperator(
            task_id='transform_dim_geolocation',
            bash_command='python /opt/airflow/spark_jobs/transform_dim_geolocation.py '
        )
        
        task_dim_dates = BashOperator(
            task_id='transform_dim_dates',
            bash_command='python /opt/airflow/spark_jobs/transform_dim_dates.py '
        )
        
        task_fact_payments = BashOperator(
            task_id='transform_fact_payments',
            bash_command='python /opt/airflow/spark_jobs/transform_fact_payments.py '
        )
        
        task_fact_order_items = BashOperator(
            task_id='transform_fact_order_items',
            bash_command='python /opt/airflow/spark_jobs/transform_fact_order_items.py '
        )
        
        task_fact_order_reviews = BashOperator(
            task_id='transform_fact_order_reviews',
            bash_command='python /opt/airflow/spark_jobs/transform_fact_order_reviews.py '
        )
        
        task_fact_orders = BashOperator(
            task_id='transform_fact_orders',
            bash_command='python /opt/airflow/spark_jobs/transform_fact_orders.py '
        )

    # 4. LOAD TO DATA WAREHOUSE (PRODUCTION)
    with TaskGroup("Load") as load_group:
        load_tasks = {}
        tables_pk = {
            "dim_customers": "customer_id",
            "dim_products": "product_id",
            "dim_sellers": "seller_id",
            "dim_geolocation": "geolocation_zip_code_prefix",
            "dim_dates": "full_date",
            "fact_payments": "order_id, payment_sequential",
            "fact_order_items": "order_id, order_item_id",
            "fact_order_reviews": "review_id",
            "fact_orders": "order_id"
        }
        
        for table, pk in tables_pk.items():
            load_tasks[table] = PythonOperator(
                task_id=f'load_{table}',
                python_callable=load_table,
                op_kwargs={"table_name": table, "pk": pk}
            )


    # Dependencies
    extract_group >> transform_group >> load_group
