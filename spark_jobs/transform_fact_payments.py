"""Build the payments fact table.

Each row in the source represents a single payment installment on an order.
The order context (``customer_id``, purchase timestamp) is attached so the
fact can be sliced without joining back to the orders table.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Fact_Payments")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    payments_df = spark.read.csv(
        f"{RAW_DIR}/olist_order_payments_dataset.csv",
        header=True,
        inferSchema=True,
    )
    orders_df = spark.read.csv(
        f"{RAW_DIR}/olist_orders_dataset.csv",
        header=True,
        inferSchema=True,
    )

    fact_df = (
        payments_df
        # Inner join: a payment without an order is not analytically useful.
        .join(orders_df, on="order_id", how="inner")
        .withColumn("order_purchase_date_fk", to_date(col("order_purchase_timestamp")))
        .withColumn("order_purchase_timestamp", col("order_purchase_timestamp").cast("timestamp"))
        .select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
            "customer_id",
            "order_purchase_date_fk",
            "order_purchase_timestamp",
        )
    )

    fact_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/fact_payments")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
