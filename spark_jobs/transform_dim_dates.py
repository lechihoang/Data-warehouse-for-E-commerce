import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, month, dayofmonth, quarter, dayofweek, when

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Dim_Dates") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    df = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_orders") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    dates_df = df.select(to_date(col("order_purchase_timestamp")).alias("full_date")).na.drop().dropDuplicates()
    
    df_transformed = dates_df.withColumn("year", year(col("full_date"))) \
                             .withColumn("quarter", quarter(col("full_date"))) \
                             .withColumn("month", month(col("full_date"))) \
                             .withColumn("day", dayofmonth(col("full_date"))) \
                             .withColumn("day_of_week", dayofweek(col("full_date"))) \
                             .withColumn("is_weekend", when(dayofweek(col("full_date")).isin([1, 7]), 1).otherwise(0))
                       
    df_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_dim_dates") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
