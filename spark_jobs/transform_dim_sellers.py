import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lpad, initcap, trim

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Dim_Sellers") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    df = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_sellers") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    df_transformed = df.withColumn("seller_zip_code_prefix", lpad(col("seller_zip_code_prefix").cast("string"), 5, "0")) \
                       .withColumn("seller_city", initcap(trim(col("seller_city")))) \
                       .withColumn("seller_state", trim(col("seller_state")))
                       
    df_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_dim_sellers") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
