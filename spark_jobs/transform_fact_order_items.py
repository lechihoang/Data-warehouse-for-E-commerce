"""Build the order items fact table.

Combines each line of every order with the parent order's lifecycle dates
and an aggregated review score, so BI can analyze revenue, delays and
satisfaction at the line-item level.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, datediff, max as spark_max, to_date, when

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Fact_Order_Items")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    orders_df = spark.read.csv(
        f"{RAW_DIR}/olist_orders_dataset.csv",
        header=True,
        inferSchema=True,
    )
    items_df = spark.read.csv(
        f"{RAW_DIR}/olist_order_items_dataset.csv",
        header=True,
        inferSchema=True,
    )
    reviews_df = spark.read.csv(
        f"{RAW_DIR}/olist_order_reviews_dataset.csv",
        header=True,
        inferSchema=True,
    )

    # An order can have several reviews; the headline score is the best one.
    review_score_by_order_df = (
        reviews_df
        .groupBy("order_id")
        .agg(spark_max("review_score").alias("review_score"))
    )

    fact_df = (
        items_df
        .join(orders_df, on="order_id", how="inner")
        .join(review_score_by_order_df, on="order_id", how="left")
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
        .withColumn("shipping_limit_date", col("shipping_limit_date").cast("timestamp"))
    )

    fact_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/fact_order_items")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
