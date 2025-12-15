import logging
import os
import glob
import pandas as pd
from sqlalchemy import create_engine, text

def get_engine():
    # Kết nối trực tiếp tới DB thông qua SQLAlchemy
    return create_engine('postgresql+psycopg2://airflow:airflow@postgres/airflow')

# Removed parquet loading

def load_table(table_name, pk):
    engine = get_engine()
    
    with engine.begin() as conn:
        # 1. Ensure production table exists (copy schema from staging if not)
        conn.execute(text(f"CREATE TABLE IF NOT EXISTS dwh.{table_name} AS SELECT * FROM public.tmp_{table_name} LIMIT 0;"))
        
        # 2. SCD Type 1 Upsert: Delete existing records that match staging PKs
        pk_columns = [c.strip() for c in pk.split(",")]
        join_condition = " AND ".join([f"dwh.{table_name}.{c} = public.tmp_{table_name}.{c}" for c in pk_columns])
        
        conn.execute(text(f"""
            DELETE FROM dwh.{table_name}
            USING public.tmp_{table_name}
            WHERE {join_condition};
        """))
        
        # 3. Insert new/updated records from staging
        conn.execute(text(f"INSERT INTO dwh.{table_name} SELECT * FROM public.tmp_{table_name};"))
        
        # 4. Drop tmp table to save space
        conn.execute(text(f"DROP TABLE public.tmp_{table_name};"))
        
        # 5. Create Indexes if it is a fact table
        if table_name == "fact_order_items":
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_items_order_id ON dwh.fact_order_items(order_id);"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_items_product_id ON dwh.fact_order_items(product_id);"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_items_customer_id ON dwh.fact_order_items(customer_id);"))
        elif table_name == "fact_payments":
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_payments_order_id ON dwh.fact_payments(order_id);"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_payments_customer_id ON dwh.fact_payments(customer_id);"))
        elif table_name == "fact_orders":
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_orders_order_id ON dwh.fact_orders(order_id);"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS idx_fact_orders_customer_id ON dwh.fact_orders(customer_id);"))
            
    logging.info(f"Promoted {table_name} to production Data Warehouse (schema dwh) successfully using SCD Type 1 (Upsert).")
