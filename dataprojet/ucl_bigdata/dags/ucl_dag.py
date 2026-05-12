"""
UCL Big Data Project - DAG Airflow Principal
Pipeline complet : Ingestion -> Formatting -> Combination -> Indexing
Schedule : quotidien (23h UTC)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import subprocess
import sys
import os

# Chemin racine du projet (adapter si besoin)
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


default_args = {
    "owner": "ucl_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def run_script(script_path):
    """Execute un script Python et leve une exception si erreur."""
    result = subprocess.run(
        [sys.executable, os.path.join(PROJECT_ROOT, script_path)],
        capture_output=True, text=True, cwd=PROJECT_ROOT
    )
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        raise Exception(f"Script {script_path} a echoue (code {result.returncode})")
    return result.stdout


with DAG(
    dag_id="ucl_pipeline",
    default_args=default_args,
    description="Pipeline Big Data UCL - API Football -> Kibana",
    schedule_interval="0 23 * * *",   # Tous les jours a 23h UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["ucl", "bigdata", "football"],
) as dag:

    # ── Task 1 : Ingestion ──
    t_ingest = PythonOperator(
        task_id="ingestion_raw",
        python_callable=lambda: run_script("ingestion/ingest_ucl.py"),
        doc_md="Recupere matchs, classements et top buteurs UCL via api-football",
    )

    # ── Task 2 : Formatting ──
    t_format = BashOperator(
        task_id="formatting_spark",
        bash_command=f"cd {PROJECT_ROOT} && python formatting/formatting_spark.py",
        doc_md="Transforme le JSON brut en Parquet normalise avec Spark",
    )

    # ── Task 3 : Combination ──
    t_combine = BashOperator(
        task_id="combination_spark",
        bash_command=f"cd {PROJECT_ROOT} && python combination/combination_spark.py",
        doc_md="Croise les sources et calcule les KPIs UCL avec Spark",
    )

    # ── Task 4 : Indexing ──
    t_index = PythonOperator(
        task_id="indexing_elastic",
        python_callable=lambda: run_script("indexing/indexing_elastic.py"),
        doc_md="Indexe les resultats dans Elasticsearch pour Kibana",
    )

    # ── Pipeline ──
    t_ingest >> t_format >> t_combine >> t_index
