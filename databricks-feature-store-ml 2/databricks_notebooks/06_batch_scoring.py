# Databricks notebook source
# COMMAND ----------
# 06_batch_scoring.py
from databricks.feature_store import FeatureStoreClient, FeatureLookup
from pyspark.sql import functions as F

DB = dbutils.widgets.get("DB") if "dbutils" in globals() else "feature_repo"
fs = FeatureStoreClient()

candidates = spark.table(f"{DB}.silver_transactions").select("customer_id").distinct()

fraud_features = FeatureLookup(table_name=f"{DB}.fraud_features",
                               feature_names=["avg_txn_amt_30d","txn_count_all"],
                               lookup_key="customer_id")

scoring_set = fs.create_training_set(
    df=candidates.withColumn("label", F.lit(0)),
    feature_lookups=[fraud_features],
    label="label"
)

scoring_df = scoring_set.load_df()
display(scoring_df.limit(10))
