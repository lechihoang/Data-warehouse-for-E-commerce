import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, datediff, when, max as spark_max

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Fact_Orders") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    orders = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_orders") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    items = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_order_items") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    reviews = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_order_reviews") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .load()
        
    reviews_agg = reviews.groupBy("order_id").agg(spark_max("review_score").alias("review_score"))
    
    fact = items.join(orders, on="order_id", how="inner")
    fact = fact.join(reviews_agg, on="order_id", how="left")
    
    fact_transformed = fact.withColumn("delivery_delay_days", 
                                     datediff(col("order_delivered_customer_date"), col("order_estimated_delivery_date"))) \
                           .withColumn("is_delayed", when(col("delivery_delay_days") > 0, 1).otherwise(0)) \
                           .withColumn("order_purchase_date_fk", to_date(col("order_purchase_timestamp"))) \
                           .withColumn("order_purchase_timestamp", col("order_purchase_timestamp").cast("timestamp")) \
                           .withColumn("order_approved_at", col("order_approved_at").cast("timestamp")) \
                           .withColumn("order_delivered_carrier_date", col("order_delivered_carrier_date").cast("timestamp")) \
                           .withColumn("order_delivered_customer_date", col("order_delivered_customer_date").cast("timestamp")) \
                           .withColumn("order_estimated_delivery_date", col("order_estimated_delivery_date").cast("timestamp")) \
                           .withColumn("shipping_limit_date", col("shipping_limit_date").cast("timestamp"))
                           
    fact_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_fact_order_items") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
