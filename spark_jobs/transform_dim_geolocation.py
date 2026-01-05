"""Build the geolocation dimension from the Olist geolocation dataset.

The raw input contains multiple rows per zip-code prefix (different lat/lng
points within the same postal area). We aggregate to one row per zip code
to keep the dimension compact and usable as a foreign key.
"""
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, initcap, lpad, mean, trim

RAW_DIR = "/opt/airflow/data/raw"
PARQUET_DIR = "/opt/airflow/data/processed"

def run() -> None:
    spark = (
        SparkSession.builder
        .appName("Olist_Transform_Dim_Geolocation")
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
        .getOrCreate()
    )

    geolocation_df = spark.read.csv(
        f"{RAW_DIR}/olist_geolocation_dataset.csv",
        header=True,
        inferSchema=True,
    )

    normalized_df = (
        geolocation_df
        .withColumn("geolocation_zip_code_prefix", lpad(col("geolocation_zip_code_prefix").cast("string"), 5, "0"))
        .withColumn("geolocation_city", initcap(trim(col("geolocation_city"))))
        .withColumn("geolocation_state", trim(col("geolocation_state")))
    )

    # Multiple rows can share the same (zip, city, state); collapse to a single
    # row with averaged coordinates so the dimension has a clean PK.
    aggregated_df = (
        normalized_df
        .groupBy("geolocation_zip_code_prefix", "geolocation_city", "geolocation_state")
        .agg(
            mean("geolocation_lat").alias("geolocation_lat"),
            mean("geolocation_lng").alias("geolocation_lng"),
        )
        .dropDuplicates(["geolocation_zip_code_prefix"])
    )

    aggregated_df.write.mode("overwrite").parquet(f"{PARQUET_DIR}/dim_geolocation")

    spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
