"""Build the order reviews fact table.

Review rows are enriched with the customer who placed the order and the
review creation date, which serves as a foreign key into ``dim_dates``.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"



def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Fact_Order_Reviews")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    reviews_df = spark.read.csv(
        f"{RAW_DIR}/olist_order_reviews_dataset.csv",
        header=True,
        inferSchema=True,
    )
    orders_df = spark.read.csv(
        f"{RAW_DIR}/olist_orders_dataset.csv",
        header=True,
        inferSchema=True,
    )

    fact_df = (
        reviews_df
        .join(orders_df, on="order_id", how="inner")
        .withColumn("review_creation_date_fk", to_date(col("review_creation_date")))
        .withColumn("review_creation_date", col("review_creation_date").cast("timestamp"))
        .withColumn("review_answer_timestamp", col("review_answer_timestamp").cast("timestamp"))
        .select(
            "review_id",
            "order_id",
            "customer_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date_fk",
            "review_creation_date",
            "review_answer_timestamp",
        )
    )

    fact_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/fact_order_reviews")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
