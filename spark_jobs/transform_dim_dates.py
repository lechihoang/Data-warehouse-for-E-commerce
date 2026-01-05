"""Build the date dimension from the order purchase timestamps.

The resulting dimension is intentionally narrow: one row per calendar day
covered by the order data, enriched with calendar attributes used by the
BI dashboards.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, dayofmonth, dayofweek, month, quarter, to_date, when, year

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"



def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Dim_Dates")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    orders_df = spark.read.csv(
        f"{RAW_DIR}/olist_orders_dataset.csv",
        header=True,
        inferSchema=True,
    )

    distinct_dates_df = (
        orders_df
        .select(to_date(col("order_purchase_timestamp")).alias("full_date"))
        .na.drop()
        .dropDuplicates(["full_date"])
    )

    enriched_df = (
        distinct_dates_df
        .withColumn("year", year(col("full_date")))
        .withColumn("quarter", quarter(col("full_date")))
        .withColumn("month", month(col("full_date")))
        .withColumn("day", dayofmonth(col("full_date")))
        .withColumn("day_of_week", dayofweek(col("full_date")))
        # Spark's dayofweek: 1 = Sunday, 7 = Saturday.
        .withColumn("is_weekend", when(col("day_of_week").isin([1, 7]), 1).otherwise(0))
    )

    enriched_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/dim_dates")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
