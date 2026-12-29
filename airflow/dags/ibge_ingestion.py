
import json
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from airflow.utils.task_group import TaskGroup

from gustavo_sdk.app.airflow_functions import (
    ibge_to_bucket,
    run_raw,
    run_bronze,
    run_silver,
)


conn_bq = BaseHook.get_connection("gcp_default")

service_account_info = json.loads(
    conn_bq.extra_dejson["keyfile_dict"]
)

project_id = service_account_info["project_id"]


today = datetime.now()

ano = today.year
mes = f"{today.month:02d}"
dia = f"{today.day:02d}"

hive_partition = (
    f"partition_year={ano}/"
    f"partition_month={mes}/"
    f"partition_day={dia}"
)


endpoints = [
    "regioes",
    "estados",
    "municipios",
    "mesorregioes",
    "microrregioes",
    "regioes-imediatas",
    "regioes-intermediarias",
]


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
    dag_id="ibge_ingestion",
    start_date=datetime(2026, 12, 24),
    schedule=None,
    catchup=False,
) as dag:


    with TaskGroup(
        group_id="ingestion",
        prefix_group_id=False,
    ) as ingestion_group:

        ingestion_tasks = {}

        for endpoint in endpoints:

            task_id = endpoint.replace("-", "_")

            ingestion_tasks[endpoint] = PythonOperator(
                task_id=f"ingestion_{task_id}",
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


    with TaskGroup(
        group_id="raw",
        prefix_group_id=False,
    ) as raw_group:

        raw_tasks = {}

        for endpoint in endpoints:

            task_id = endpoint.replace("-", "_")

            raw_tasks[endpoint] = PythonOperator(
                task_id=f"raw_{task_id}",
                python_callable=run_raw,
                op_kwargs={
                    "project_id": project_id,
                    "schema": "ibge_raw",
                    "system": "ibge",
                    "table": endpoint,
                    "bucket_name": "gustavo-data-plataform-raw",
                    "year": str(ano),
                    "month": mes,
                    "day": dia,
                    "credentials_json": service_account_info,
                },
            )


    with TaskGroup(
        group_id="bronze",
        prefix_group_id=False,
    ) as bronze_group:

        bronze_tasks = {}

        for endpoint in endpoints:

            task_id = endpoint.replace("-", "_")

            bronze_tasks[endpoint] = PythonOperator(
                task_id=f"bronze_{task_id}",
                python_callable=run_bronze,
                op_kwargs={
                    "project_id": project_id,
                    "system": "ibge",
                    "table": endpoint,
                    "pk": "id",
                    "credentials_json": service_account_info,
                },
            )


    with TaskGroup(
        group_id="silver",
        prefix_group_id=False,
    ) as silver_group:

        silver_tasks = {}

        for dimension in silver_dimensions:

            silver_tasks[dimension] = PythonOperator(
                task_id=f"silver_{dimension}",
                python_callable=run_silver,
                op_kwargs={
                    "sql_path": str(
                        Path(__file__).resolve().parents[1]
                        / "plugins"
                        / "gustavo_sdk"
                        / "sql"
                        / "silver"
                        / "ibge"
                        / f"dim_{dimension}.sql"
                    ),
                    "credentials_json": service_account_info,
                },
            )

    for endpoint in endpoints:

        ingestion_tasks[endpoint] >> raw_tasks[endpoint]

        raw_tasks[endpoint] >> bronze_tasks[endpoint]


    bronze_group >> silver_tasks["regiao"]

    silver_tasks["regiao"] >> silver_tasks["estado"]

    silver_tasks["estado"] >> silver_tasks["mesorregiao"]

    silver_tasks["mesorregiao"] >> silver_tasks["microrregiao"]


    silver_tasks["estado"] >> silver_tasks["regiao_intermediaria"]

    silver_tasks["regiao_intermediaria"] >> silver_tasks["regiao_imediata"]


    silver_tasks["microrregiao"] >> silver_tasks["municipio"]

    silver_tasks["regiao_imediata"] >> silver_tasks["municipio"]
