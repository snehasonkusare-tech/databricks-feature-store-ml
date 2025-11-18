# Databricks notebook source
# COMMAND ----------
# 03_register_features.py
from pyspark.sql import functions as F
from databricks.feature_store import FeatureStoreClient

DB = dbutils.widgets.get("DB") if "dbutils" in globals() else "feature_repo"
features_base = "dbfs:/mnt/feature_proj/features"

txn = spark.table(f"{DB}.silver_transactions")
cust = spark.table(f"{DB}.silver_customers")
intx = spark.table(f"{DB}.silver_interactions")

fraud_feat = (txn.groupBy("customer_id")
    .agg(F.avg("amount").alias("avg_txn_amt_30d"),
         F.count("*").alias("txn_count_all"))
   )

engage = (intx.groupBy("customer_id")
          .agg(F.max("event_ts").alias("last_event_ts"),
               F.count("*").alias("events_all"))
         )
churn_feat = (cust.join(engage, "customer_id", "left")
              .withColumn("tenure_days", F.datediff(F.current_timestamp(), F.col("signup_ts")))
              .withColumn("days_since_last_event", F.datediff(F.current_timestamp(), F.col("last_event_ts")))
              .select("customer_id", "tenure_days", "days_since_last_event", "events_all")
             )

(fraud_feat.write.mode("overwrite").format("delta").save(f"{features_base}/fraud_features"))
(churn_feat.write.mode("overwrite").format("delta").save(f"{features_base}/churn_features"))

fs = FeatureStoreClient()
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

fs.create_table(name=f"{DB}.fraud_features", primary_keys=["customer_id"], schema=fraud_feat.schema,
                description="Aggregated transaction features for fraud detection")
fs.write_table(name=f"{DB}.fraud_features", df=fraud_feat, mode="overwrite")

fs.create_table(name=f"{DB}.churn_features", primary_keys=["customer_id"], schema=churn_feat.schema,
                description="Engagement features for churn modelling")
fs.write_table(name=f"{DB}.churn_features", df=churn_feat, mode="overwrite")
