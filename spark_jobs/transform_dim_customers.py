"""Build the customer dimension from the Olist customers dataset.

The raw input contains zip-code prefixes as integers and free-form city/state
names. We normalize those before writing the result so downstream joins against
``dim_geolocation`` and ``dim_sellers`` work reliably.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, initcap, lpad, trim

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Dim_Customers")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    customers_df = spark.read.csv(
        f"{RAW_DIR}/olist_customers_dataset.csv",
        header=True,
        inferSchema=True,
    )

    transformed_df = (
        customers_df
        # Brazilian zip codes are 5 digits; integer columns drop leading zeros.
        .withColumn("customer_zip_code_prefix", lpad(col("customer_zip_code_prefix").cast("string"), 5, "0"))
        .withColumn("customer_city", initcap(trim(col("customer_city"))))
        .withColumn("customer_state", trim(col("customer_state")))
    )

    transformed_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/dim_customers")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
