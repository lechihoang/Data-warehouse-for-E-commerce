import logging
import os
import pandas as pd
from sqlalchemy import create_engine, text

def extract_and_load_to_staging(raw_dir='/opt/airflow/data/raw'):
    # Lấy kết nối tới Postgres trực tiếp
    engine = create_engine('postgresql+psycopg2://airflow:airflow@postgres/airflow')
        
    # Tạo schema staging nếu chưa có
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS staging;"))
        
    # Danh sách các file CSV gốc
    tables_map = {
        "product_category_name_translation": "product_category_name_translation",
        "olist_geolocation_dataset": "geolocation",
        "olist_sellers_dataset": "sellers",
        "olist_customers_dataset": "customers",
        "olist_products_dataset": "products",
        "olist_orders_dataset": "orders",
        "olist_order_items_dataset": "order_items",
        "olist_order_payments_dataset": "payments",
        "olist_order_reviews_dataset": "order_reviews"
    }
    
    for csv_name, table in tables_map.items():
        csv_path = f"{raw_dir}/{csv_name}.csv"
        if os.path.exists(csv_path):
            # Trích xuất dữ liệu từ nguồn (CSV)
            df = pd.read_csv(csv_path)
            
            # Lưu dữ liệu thô vào schema staging trong PostgreSQL
            df.to_sql(
                f"stg_{table}",
                engine,
                schema='staging',
                if_exists='replace',
                index=False
            )
            logging.info(f"Đã trích xuất và lưu bảng {table} từ raw CSV vào PostgreSQL schema staging.")
