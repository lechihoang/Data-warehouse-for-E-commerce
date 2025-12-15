import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Fact_Order_Reviews") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    reviews = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_order_reviews") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    orders = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_orders") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    # Join to get order context (customer)
    fact = reviews.join(orders, on="order_id", how="inner")
    
    fact_transformed = fact.withColumn("review_creation_date_fk", to_date(col("review_creation_date"))) \
                           .withColumn("review_creation_date", col("review_creation_date").cast("timestamp")) \
                           .withColumn("review_answer_timestamp", col("review_answer_timestamp").cast("timestamp")) \
                           .select(
                               "review_id", 
                               "order_id", 
                               "customer_id",
                               "review_score", 
                               "review_comment_title", 
                               "review_comment_message", 
                               "review_creation_date_fk", 
                               "review_creation_date",
                               "review_answer_timestamp"
                           )
                           
    fact_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_fact_order_reviews") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
