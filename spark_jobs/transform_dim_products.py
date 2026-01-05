"""Build the product dimension, joining category translations onto product attributes.

The raw products table stores category names only in Portuguese; the
translation table maps them to English. The volume column is derived to
give BI a single physical-size metric.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Dim_Products")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    products_df = spark.read.csv(
        f"{RAW_DIR}/olist_products_dataset.csv",
        header=True,
        inferSchema=True,
    )
    translations_df = spark.read.csv(
        f"{RAW_DIR}/product_category_name_translation.csv",
        header=True,
        inferSchema=True,
    )

    enriched_df = (
        products_df
        # Left join so products whose category is not translated are still kept.
        .join(translations_df, on="product_category_name", how="left")
        .withColumn(
            "product_volume_cm3",
            col("product_length_cm") * col("product_height_cm") * col("product_width_cm"),
        )
    )

    enriched_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/dim_products")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
