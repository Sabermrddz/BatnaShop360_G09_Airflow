"""DAG batnashop_etl : ingest_csv -> validate_data -> load_staging -> check_kpis"""
import os, sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(__file__))   # pour importer tasks.py

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.python import PythonOperator
import tasks


def _ingest():
    tasks.ingest_csv()


def _validate(params):
    # strict=True -> échec volontaire si des exceptions existent (échec contrôlé)
    tasks.validate_data(strict=bool(params["strict"]))


def _load():
    tasks.load_staging()


def _kpis():
    tasks.check_kpis()


with DAG(
    dag_id="batnashop_etl",
    description="BatnaShop 360 - G9 : ingestion, validation, chargement, contrôle KPI",
    start_date=datetime(2026, 1, 1),
    schedule=("* * * * *"),                 # déclenchement manuel
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=10)},
    params={"strict": Param(False, type="boolean",
                            description="True = échoue si des exceptions sont trouvées")},
    tags=["batnashop", "G9"],
) as dag:
    ingest_csv = PythonOperator(task_id="ingest_csv", python_callable=_ingest)
    validate_data = PythonOperator(task_id="validate_data", python_callable=_validate)
    load_staging = PythonOperator(task_id="load_staging", python_callable=_load)
    check_kpis = PythonOperator(task_id="check_kpis", python_callable=_kpis)

    ingest_csv >> validate_data >> load_staging >> check_kpis