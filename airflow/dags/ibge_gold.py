
import json
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

from gustavo_sdk.app.airflow_functions import run_gold


conn_bq = BaseHook.get_connection("gcp_default")

service_account_info = json.loads(
    conn_bq.extra_dejson["keyfile_dict"]
)


SQL_PATH = (
    Path(__file__).resolve().parents[1]
    / "plugins"
    / "gustavo_sdk"
    / "sql"
    / "gold"
    / "ibge"
)


with DAG(
    dag_id="ibge_gold",
    start_date=datetime(2026, 12, 24),
    schedule=None,
    catchup=False,
) as dag:

    gold_obt_municipios = PythonOperator(
        task_id="gold_obt_municipios",
        python_callable=run_gold,
        op_kwargs={
            "sql_path": str(
                SQL_PATH / "obt_municipios.sql"
            ),
            "credentials_json": service_account_info,
        },
    )
