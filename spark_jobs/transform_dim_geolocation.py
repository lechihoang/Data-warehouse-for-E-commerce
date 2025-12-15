import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lpad, initcap, trim, mean

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Dim_Geolocation") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    df = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_geolocation") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    df_cleaned = df.withColumn("geolocation_zip_code_prefix", lpad(col("geolocation_zip_code_prefix").cast("string"), 5, "0")) \
                   .withColumn("geolocation_city", initcap(trim(col("geolocation_city")))) \
                   .withColumn("geolocation_state", trim(col("geolocation_state")))
                   
    df_transformed = df_cleaned.groupBy("geolocation_zip_code_prefix", "geolocation_city", "geolocation_state") \
        .agg(
            mean("geolocation_lat").alias("geolocation_lat"),
            mean("geolocation_lng").alias("geolocation_lng")
        ).dropDuplicates(["geolocation_zip_code_prefix"])
                       
    df_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_dim_geolocation") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
