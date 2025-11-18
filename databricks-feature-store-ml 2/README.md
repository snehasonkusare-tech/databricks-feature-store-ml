# 🧠 Databricks Feature Store & ML Platform (Fraud + Churn)

An end-to-end project that builds a **reusable Feature Store** on **Databricks** and trains two models that share features:
- 🧾 **Fraud Detection** (transaction-level)
- 👥 **Customer Churn** (user-level)

It demonstrates a modern **Lakehouse** architecture (Bronze/Silver/Gold), **Databricks Feature Store**, **MLflow**, and **Databricks Jobs/Airflow** orchestration.

---

## 🚀 Architecture

```
Raw (S3) → Bronze Delta → Silver Delta → Feature Engineering → Databricks Feature Store
                                             ↘ ML training (Fraud/Churn) → MLflow Model Registry → Batch/Online Serving
```

**Key Components**
- `01_data_ingestion.py` – Land raw data to Bronze Delta (schema, dedup).
- `02_feature_engineering.py` – Build Silver tables and aggregate features.
- `03_register_features.py` – Register features into **Databricks Feature Store**.
- `04_train_fraud_model.py` – Train/log fraud model using Feature Lookups.
- `05_train_churn_model.py` – Train/log churn model using Feature Lookups.
- `06_batch_scoring.py` – Batch inference reading from Feature Store.
- `airflow/dags/feature_store_pipeline_dag.py` – Orchestrate jobs via Databricks REST API.
- `scripts/generate_synthetic_data.py` – Create sample CSVs for raw layer.
- `configs/databricks_config.json` – Workspace host, token, job settings.

---

## 🧰 Tech Stack
- **Databricks** (Runtime 13+ ML), **Delta Lake**, **Databricks Feature Store**
- **Spark (PySpark)**, **MLflow**
- **Orchestration**: Airflow or Databricks Jobs
- **Storage**: AWS S3 (paths can be switched to ADLS with `abfss://`)

---

## ⚙️ Setup

1) **Generate synthetic data (optional local preview)**  
   Run `scripts/generate_synthetic_data.py` and upload CSVs to S3 (or use DBFS):
   - `s3://<bucket>/feature_proj/raw/transactions/*.csv`
   - `s3://<bucket>/feature_proj/raw/customers/*.csv`
   - `s3://<bucket>/feature_proj/raw/interactions/*.csv`

2) **Import notebooks to Databricks**  
   Upload all files in `databricks_notebooks/` to your workspace (or use Repos).

3) **Create/attach a cluster** (DBR ML 13+ recommended).

4) **Run notebooks in order** or schedule via Databricks Jobs:
   - 01 → 02 → 03 → 04 → 05 → 06

5) **(Optional) Airflow orchestration**  
   Set environment variables in Airflow for Databricks host & token (or `.env`) and enable DAG.

---

## 📂 Paths & Tables (defaults)

- **Locations (DBFS):**
  - Bronze: `dbfs:/mnt/feature_proj/bronze/...`
  - Silver: `dbfs:/mnt/feature_proj/silver/...`
  - Features: `dbfs:/mnt/feature_proj/features/...`

- **Delta Tables (default database `feature_repo`):**
  - Bronze: `feature_repo.bronze_transactions`, `feature_repo.bronze_customers`, `feature_repo.bronze_interactions`
  - Silver:  `feature_repo.silver_transactions`, `feature_repo.silver_customers`, `feature_repo.silver_interactions`
  - Feature Store Tables: `feature_repo.fraud_features`, `feature_repo.churn_features`

> Change these in the config block at the top of each notebook.

---

## 🔐 Config & Secrets

Fill **configs/databricks_config.json** (or use Databricks secrets):
```json
{
  "host": "https://<your-databricks-workspace-url>",
  "token": "dapi...",
  "cluster_id": "<cluster-id-or-policy>",
  "s3_base": "s3://your-bucket/feature_proj",
  "db": "feature_repo"
}
```

For Airflow, set environment variables or mount a connection for Databricks.

---

## 🧪 What you’ll learn

- Designing reusable **entity-centric features** for multiple models
- Registering and **serving features** via **Databricks Feature Store**
- Using **Feature Lookups** for consistent training/serving
- Tracking experiments and models in **MLflow**
- Scheduling **production pipelines** using Airflow/Databricks Jobs

---

## 🧑‍🎓 Suggested Enhancements
- Add **Great Expectations** checks in Silver layer
- Create **Unity Catalog**-managed tables & permissions
- Add **online feature serving** (Redis/AWS Aurora) via Feature Serving
- Add **model monitoring** dashboards with Databricks SQL
