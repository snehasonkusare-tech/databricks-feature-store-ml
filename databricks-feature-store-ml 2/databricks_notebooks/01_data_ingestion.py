# Databricks notebook source
# COMMAND ----------
# 01_data_ingestion.py
from pyspark.sql import functions as F

S3_BASE = dbutils.widgets.get("S3_BASE") if "dbutils" in globals() else "s3://your-bucket/feature_proj"
DB = dbutils.widgets.get("DB") if "dbutils" in globals() else "feature_repo"

bronze_base = "dbfs:/mnt/feature_proj/bronze"
raw_txn = f"{S3_BASE}/raw/transactions/*.csv"
raw_cust = f"{S3_BASE}/raw/customers/*.csv"
raw_intx = f"{S3_BASE}/raw/interactions/*.csv"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

txn_df = (spark.read.option("header", True).csv(raw_txn)
    .withColumn("txn_ts", F.to_timestamp("txn_ts"))
    .withColumn("amount", F.col("amount").cast("double"))
    .withColumn("customer_id", F.col("customer_id").cast("long"))
    .dropDuplicates(["transaction_id"]))

(txn_df.write.mode("overwrite").format("delta")
 .option("overwriteSchema", "true")
 .save(f"{bronze_base}/transactions"))

spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.bronze_transactions USING DELTA LOCATION '{bronze_base}/transactions'")

cust_df = (spark.read.option("header", True).csv(raw_cust)
    .withColumn("customer_id", F.col("customer_id").cast("long"))
    .withColumn("signup_ts", F.to_timestamp("signup_ts"))
    .dropDuplicates(["customer_id"]))

(cust_df.write.mode("overwrite").format("delta")
 .option("overwriteSchema","true")
 .save(f"{bronze_base}/customers"))

spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.bronze_customers USING DELTA LOCATION '{bronze_base}/customers'")

intx_df = (spark.read.option("header", True).csv(raw_intx)
    .withColumn("customer_id", F.col("customer_id").cast("long"))
    .withColumn("event_ts", F.to_timestamp("event_ts"))
    .dropDuplicates(["event_id"]))

(intx_df.write.mode("overwrite").format("delta")
 .option("overwriteSchema","true")
 .save(f"{bronze_base}/interactions"))

spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.bronze_interactions USING DELTA LOCATION '{bronze_base}/interactions'")
