
import json
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

from gustavo_sdk.app.airflow_functions import run_silver


conn_bq = BaseHook.get_connection("gcp_default")

service_account_info = json.loads(
    conn_bq.extra_dejson["keyfile_dict"]
)

SQL_PATH = (
    Path(__file__).resolve().parents[1]
    / "plugins"
    / "gustavo_sdk"
    / "sql"
    / "silver"
    / "ibge"
)


silver_dimensions = [
    "regiao",
    "estado",
    "mesorregiao",
    "microrregiao",
    "regiao_intermediaria",
    "regiao_imediata",
    "municipio",
]


with DAG(
    dag_id="ibge_silver",
    start_date=datetime(2026, 12, 24),
    schedule=None,
    catchup=False,
) as dag:

    silver_tasks = {}

    for dimension in silver_dimensions:

        silver_tasks[dimension] = PythonOperator(
            task_id=f"silver_{dimension}",
            python_callable=run_silver,
            op_kwargs={
                "sql_path": str(
                    SQL_PATH / f"dim_{dimension}.sql"
                ),
                "credentials_json": service_account_info,
            },
        )



    silver_tasks["regiao"] >> silver_tasks["estado"]

    silver_tasks["estado"] >> silver_tasks["mesorregiao"]

    silver_tasks["mesorregiao"] >> silver_tasks["microrregiao"]


    silver_tasks["estado"] >> silver_tasks["regiao_intermediaria"]

    silver_tasks["regiao_intermediaria"] >> silver_tasks["regiao_imediata"]


    silver_tasks["microrregiao"] >> silver_tasks["municipio"]

    silver_tasks["regiao_imediata"] >> silver_tasks["municipio"]
