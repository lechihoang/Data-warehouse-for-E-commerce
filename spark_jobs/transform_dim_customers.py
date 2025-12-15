import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lpad, initcap, trim

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Dim_Customers") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    df = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_customers") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    df_transformed = df.withColumn("customer_zip_code_prefix", lpad(col("customer_zip_code_prefix").cast("string"), 5, "0")) \
                       .withColumn("customer_city", initcap(trim(col("customer_city")))) \
                       .withColumn("customer_state", trim(col("customer_state")))
                       
    df_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_dim_customers") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
