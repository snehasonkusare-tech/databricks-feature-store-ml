# Databricks notebook source
# COMMAND ----------
# 02_feature_engineering.py
from pyspark.sql import functions as F

DB = dbutils.widgets.get("DB") if "dbutils" in globals() else "feature_repo"
silver_base = "dbfs:/mnt/feature_proj/silver"

txn_bronze = spark.table(f"{DB}.bronze_transactions")
cust_bronze = spark.table(f"{DB}.bronze_customers")
intx_bronze = spark.table(f"{DB}.bronze_interactions")

txn_silver = (txn_bronze
              .filter(F.col("amount").isNotNull() & (F.col("amount") > 0))
              .withColumn("txn_date", F.to_date("txn_ts"))
             )

cust_silver = (cust_bronze.filter(F.col("customer_id").isNotNull()))
intx_silver = (intx_bronze.filter(F.col("customer_id").isNotNull()))

(txn_silver.write.mode("overwrite").format("delta").option("overwriteSchema","true").save(f"{silver_base}/transactions"))
spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.silver_transactions USING DELTA LOCATION '{silver_base}/transactions'")

(cust_silver.write.mode("overwrite").format("delta").option("overwriteSchema","true").save(f"{silver_base}/customers"))
spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.silver_customers USING DELTA LOCATION '{silver_base}/customers'")

(intx_silver.write.mode("overwrite").format("delta").option("overwriteSchema","true").save(f"{silver_base}/interactions"))
spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.silver_interactions USING DELTA LOCATION '{silver_base}/interactions'")
