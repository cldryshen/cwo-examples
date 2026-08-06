"""
Simple DAG running a job in the CDE env
"""

from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from cloudera.airflow.providers.operators.cde import CdeRunJobOperator


def log_success():
    print("Spark job completed successfully!")


with DAG(
    dag_id="sample_dag",
    start_date=pendulum.datetime(2026, 8, 6, tz="UTC"),
    schedule="30 * * * *",
    catchup=False,
) as dag:
    get_current_timestamp = CdeRunJobOperator(
        task_id="get_current_timestamp_pipeline",
        job_name="sparkjobnew-1",
        connection_id="awc-cde",
        wait=True,
    )

    success_operator = PythonOperator(
        task_id="success_operator",
        python_callable=log_success,
    )

    get_current_timestamp >> success_operator
