import logging

from pyspark.sql import SparkSession

def run():
    spark = SparkSession.builder \
        .appName("Olist_Transform_Dim_Payments") \
        .config('spark.jars.packages', 'org.postgresql:postgresql:42.6.0') \
        .getOrCreate()
        
    payments = spark.read.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "staging.stg_payments") \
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
        
    # Join to get order context (customer, purchase date)
    from pyspark.sql.functions import col, to_date
    fact = payments.join(orders, on="order_id", how="inner")
    
    fact_transformed = fact.withColumn("order_purchase_date_fk", to_date(col("order_purchase_timestamp"))) \
                           .withColumn("order_purchase_timestamp", col("order_purchase_timestamp").cast("timestamp")) \
                           .select(
                               "order_id", 
                               "payment_sequential", 
                               "payment_type", 
                               "payment_installments", 
                               "payment_value", 
                               "customer_id", 
                               "order_purchase_date_fk", 
                               "order_purchase_timestamp"
                           )
                           
    fact_transformed.write.format("jdbc") \
        .option("driver", "org.postgresql.Driver") \
        .option("url", "jdbc:postgresql://postgres:5432/airflow") \
        .option("dbtable", "public.tmp_fact_payments") \
        .option("user", "airflow") \
        .option("password", "airflow") \
        .mode("overwrite") \
        .save()
    spark.stop()

if __name__ == '__main__':
    run()
