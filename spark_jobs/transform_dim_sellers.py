"""Build the seller dimension from the Olist sellers dataset."""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, initcap, lpad, trim

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Dim_Sellers")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    sellers_df = spark.read.csv(
        f"{RAW_DIR}/olist_sellers_dataset.csv",
        header=True,
        inferSchema=True,
    )

    transformed_df = (
        sellers_df
        .withColumn("seller_zip_code_prefix", lpad(col("seller_zip_code_prefix").cast("string"), 5, "0"))
        .withColumn("seller_city", initcap(trim(col("seller_city"))))
        .withColumn("seller_state", trim(col("seller_state")))
    )

    transformed_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/dim_sellers")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
