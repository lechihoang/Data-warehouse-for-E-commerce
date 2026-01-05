"""Build the orders accumulating-snapshot fact table.

This table tracks the full lifecycle of each order and pre-computes the
delivery delay and a binary late flag, so dashboards do not have to derive
them at query time.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, datediff, to_date, when

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Fact_Orders_Snapshot")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    orders_df = spark.read.csv(
        f"{RAW_DIR}/olist_orders_dataset.csv",
        header=True,
        inferSchema=True,
    )

    fact_df = (
        orders_df
        .withColumn(
            "delivery_delay_days",
            datediff(col("order_delivered_customer_date"), col("order_estimated_delivery_date")),
        )
        .withColumn("is_delayed", when(col("delivery_delay_days") > 0, 1).otherwise(0))
        .withColumn("order_purchase_date_fk", to_date(col("order_purchase_timestamp")))
        .withColumn("order_purchase_timestamp", col("order_purchase_timestamp").cast("timestamp"))
        .withColumn("order_approved_at", col("order_approved_at").cast("timestamp"))
        .withColumn("order_delivered_carrier_date", col("order_delivered_carrier_date").cast("timestamp"))
        .withColumn("order_delivered_customer_date", col("order_delivered_customer_date").cast("timestamp"))
        .withColumn("order_estimated_delivery_date", col("order_estimated_delivery_date").cast("timestamp"))
    )

    fact_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/fact_orders")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
