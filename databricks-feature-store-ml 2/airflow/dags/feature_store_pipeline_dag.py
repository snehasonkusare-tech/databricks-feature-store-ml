from datetime import datetime
import os, requests, json
from airflow import DAG
from airflow.operators.python import PythonOperator

CONFIG_PATH = os.getenv("DBX_CONFIG_JSON", "/opt/airflow/dags/databricks_config.json")

def _load_config():
    with open(CONFIG_PATH) as f:
        return json.load(f)

def run_notebook(path, params=None):
    cfg = _load_config()
    host, token, cluster_id = cfg["host"], cfg["token"], cfg["cluster_id"]
    url = f"{host}/api/2.1/jobs/runs/submit"
    payload = {
        "run_name": f"run_{os.path.basename(path)}",
        "tasks": [{
            "task_key": "nb",
            "notebook_task": {"notebook_path": path, "base_parameters": params or {}},
            "existing_cluster_id": cluster_id
        }]
    }
    r = requests.post(url, headers={"Authorization": f"Bearer {token}"}, json=payload, timeout=60)
    r.raise_for_status()
    return r.json().get("run_id")

default_args = {"owner":"sneha","retries":0}
with DAG("feature_store_pipeline", start_date=datetime(2025,11,1), schedule_interval="@daily", catchup=False, default_args=default_args) as dag:
    t1 = PythonOperator(task_id="ingestion", python_callable=lambda: run_notebook("/Repos/feature-store/01_data_ingestion", {"DB":"feature_repo"}))
    t2 = PythonOperator(task_id="feature_engineering", python_callable=lambda: run_notebook("/Repos/feature-store/02_feature_engineering", {"DB":"feature_repo"}))
    t3 = PythonOperator(task_id="register_features", python_callable=lambda: run_notebook("/Repos/feature-store/03_register_features", {"DB":"feature_repo"}))
    t4 = PythonOperator(task_id="train_fraud", python_callable=lambda: run_notebook("/Repos/feature-store/04_train_fraud_model", {"DB":"feature_repo"}))
    t5 = PythonOperator(task_id="train_churn", python_callable=lambda: run_notebook("/Repos/feature-store/05_train_churn_model", {"DB":"feature_repo"}))
    t6 = PythonOperator(task_id="batch_scoring", python_callable=lambda: run_notebook("/Repos/feature-store/06_batch_scoring", {"DB":"feature_repo"}))

    t1 >> t2 >> t3 >> [t4, t5] >> t6
