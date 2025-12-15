import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Dim_Products") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    df_prod = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_products") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    df_trans = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_product_category_name_translation") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    df_joined = df_prod.join(df_trans, on="product_category_name", how="left")
    
    df_transformed = df_joined.withColumn("product_volume_cm3", 
                                          col("product_length_cm") * col("product_height_cm") * col("product_width_cm"))
                       
    df_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_dim_products") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
