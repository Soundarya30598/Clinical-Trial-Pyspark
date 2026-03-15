from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests, json, os, subprocess, sys

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

def extract_trials(**kwargs):
    url = (
        "https://clinicaltrials.gov/api/v2/studies"
        "?query.cond=cancer&pageSize=100&format=json"
    )
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    studies = resp.json().get("studies", [])

    os.makedirs("/opt/airflow/data", exist_ok=True)
    with open("/opt/airflow/data/trials_raw.json", "w") as f:
        json.dump(studies, f)
    print(f"Extracted {len(studies)} studies")

def run_pyspark_modeling(**kwargs):
    result = subprocess.run(
        [sys.executable, "/opt/airflow/dags/pyspark_modeling.py"],
        capture_output=True, text=True
    )
    print(result.stdout)
    print(result.stderr)
    if result.returncode != 0:
        raise Exception(f"PySpark job failed:\n{result.stderr}")

def load_to_output(**kwargs):
    output_dir = "/opt/airflow/output"
    print(f"Output written to {output_dir}")
    for root, dirs, files in os.walk(output_dir):
        for file in files:
            filepath = os.path.join(root, file)
            print(filepath)

with DAG(
    dag_id="clinical_trials_etl_dag",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["pyspark", "clinical-trials"],
) as dag:

    extract = PythonOperator(
        task_id="extract_task",
        python_callable=extract_trials,
    )

    transform = PythonOperator(
        task_id="transform_task",
        python_callable=run_pyspark_modeling,
    )

    load = PythonOperator(
        task_id="load_task",
        python_callable=load_to_output,
    )

    extract >> transform >> load