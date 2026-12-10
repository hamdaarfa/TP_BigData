"""Partie 6 : DAG Airflow (NON EXÉCUTÉ ici). Traitement historique quotidien + contrôles qualité.
Dépendances : generate_check >> bronze_silver_gold >> quality_checks >> anomalies
Reprises : 2 retries espacés de 5 min ; échec si un contrôle qualité échoue (AirflowFailException)."""
import json
from datetime import datetime, timedelta
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

SRC = "/opt/app/src"; RES = "/opt/app/results/airflow_run"

def quality_checks():
    r = json.load(open(f"{RES}/batch_results.json"))
    if r["silver_rows"] <= 0:
        raise AirflowFailException("Silver vide")
    if r["rejected_rows"] / r["bronze_rows"] > 0.05:       # seuil d'échec : > 5 % de rejets
        raise AirflowFailException("Trop de rejets")
    if r["valid_rows_before_dedup"] - r["duplicates_removed"] != r["silver_rows"]:
        raise AirflowFailException("Incohérence comptage Bronze/Silver")
    if not r["df_equals_sql"]:
        raise AirflowFailException("DataFrame != SQL")

with DAG("smartcity_batch", start_date=datetime(2026, 12, 1), schedule="@daily", catchup=False,
         default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}, tags=["bigdata"]) as dag:
    check_input = BashOperator(task_id="generate_check", bash_command="test -s /opt/app/data/events_100k.json")
    batch = BashOperator(task_id="bronze_silver_gold",
                         bash_command=f"cd {SRC} && python batch.py /opt/app/data/events_100k.json {RES}")
    qc = PythonOperator(task_id="quality_checks", python_callable=quality_checks)
    anomalies = BashOperator(task_id="anomalies",
                             bash_command=f"cd {SRC} && python anomalies.py {RES}/silver "
                                          f"/opt/app/data/events_100k.json.labels.csv {RES}/anomalies")
    check_input >> batch >> qc >> anomalies
