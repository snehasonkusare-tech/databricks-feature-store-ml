# Databricks notebook source
# COMMAND ----------
# 05_train_churn_model.py
import mlflow
from databricks.feature_store import FeatureStoreClient, FeatureLookup
from pyspark.sql import functions as F
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score
from sklearn.ensemble import RandomForestClassifier
import pandas as pd

DB = dbutils.widgets.get("DB") if "dbutils" in globals() else "feature_repo"
fs = FeatureStoreClient()

cust = spark.table(f"{DB}.silver_customers")
intx = spark.table(f"{DB}.silver_interactions")
last_evt = intx.groupBy("customer_id").agg(F.max("event_ts").alias("last_event_ts"))
lbls = (cust.join(last_evt, "customer_id", "left")
        .withColumn("days_since_last_event", F.datediff(F.current_timestamp(), F.col("last_event_ts")))
        .withColumn("churned", (F.col("days_since_last_event") > 45).cast("int"))
        .select("customer_id","churned"))

training_set = fs.create_training_set(
    df=lbls,
    feature_lookups=[
        FeatureLookup(table_name=f"{DB}.churn_features",
                      feature_names=["tenure_days","days_since_last_event","events_all"],
                      lookup_key="customer_id")
    ],
    label="churned"
)

train_df = training_set.load_df().toPandas().fillna(0)
X = train_df[["tenure_days","days_since_last_event","events_all"]].values
y = train_df["churned"].values

X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=42)
model = RandomForestClassifier(n_estimators=300, max_depth=6, random_state=42)
with mlflow.start_run(run_name="churn_rf"):
    model.fit(X_tr, y_tr)
    pred = model.predict_proba(X_te)[:,1]
    auc = roc_auc_score(y_te, pred)
    mlflow.log_metric("auc", float(auc))
    mlflow.sklearn.log_model(model, "model")
