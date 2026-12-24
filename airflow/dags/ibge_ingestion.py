
import json
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

from gustavo_sdk.app.airflow_functions import ibge_to_bucket


# GCP credentials
conn_bq = BaseHook.get_connection("gcp_default")

service_account_info = json.loads(
    conn_bq.extra_dejson["keyfile_dict"]
)


# Date partition
today = datetime.now()

ano = today.year
mes = f"{today.month:02d}"
dia = f"{today.day:02d}"

hive_partition = (
    f"partition_year={ano}/"
    f"partition_month={mes}/"
    f"partition_day={dia}"
)


# IBGE endpoints
endpoints = [
    "regioes",
    "estados",
    "municipios",
    "mesorregioes",
    "microrregioes",
    "regioes-imediatas",
    "regioes-intermediarias",
]


with DAG(
    dag_id="ibge_ingestion",
    start_date=datetime(2026, 12, 24),
    schedule=None,
    catchup=False,
) as dag:

    for endpoint in endpoints:

        PythonOperator(
            task_id=f"ingestion_{endpoint.replace('-', '_')}",
            python_callable=ibge_to_bucket,
            op_kwargs={
                "endpoint": endpoint,
                "bucket_name": "gustavo-data-plataform-raw",
                "bucket_prefix": (
                    f"ibge/{endpoint}/{hive_partition}"
                ),
                "credentials_json": service_account_info,
            },
        )
