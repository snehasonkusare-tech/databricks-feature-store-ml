# Databricks notebook source
# COMMAND ----------
# 04_train_fraud_model.py
import mlflow
from databricks.feature_store import FeatureStoreClient, FeatureLookup
from pyspark.sql import functions as F
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score
import pandas as pd
import xgboost as xgb

DB = dbutils.widgets.get("DB") if "dbutils" in globals() else "feature_repo"
fs = FeatureStoreClient()

txn = spark.table(f"{DB}.silver_transactions").select("customer_id","amount","txn_ts")
labels = (txn.groupBy("customer_id")
          .agg(F.max((F.col("amount") > 500).cast("int")).alias("is_fraud")))

training_set = fs.create_training_set(
    df=labels,
    feature_lookups=[
        FeatureLookup(table_name=f"{DB}.fraud_features",
                      feature_names=["avg_txn_amt_30d","txn_count_all"],
                      lookup_key="customer_id")
    ],
    label="is_fraud"
)

train_df = training_set.load_df().toPandas().fillna(0)
X = train_df[["avg_txn_amt_30d","txn_count_all"]].values
y = train_df["is_fraud"].values

X_tr, X_te, y_tr, y_te = train_test_split(X, y, test_size=0.2, random_state=42)
model = xgb.XGBClassifier(n_estimators=200, max_depth=4, learning_rate=0.1)
with mlflow.start_run(run_name="fraud_xgb"):
    model.fit(X_tr, y_tr)
    pred = model.predict_proba(X_te)[:,1]
    auc = roc_auc_score(y_te, pred)
    mlflow.log_metric("auc", float(auc))
    mlflow.sklearn.log_model(model, "model")
