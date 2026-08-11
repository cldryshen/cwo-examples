from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from cloudera.airflow.providers.operators.cde import CdeRunJobOperator


def log_success():
    print("Job completed successfully!")


with DAG(
    dag_id="ai_news_hourly_ingestion_dag",
    start_date=pendulum.datetime(2026, 8, 11, tz="UTC"),
    schedule="0 * * * *",
    catchup=False,
) as dag:
    trigger_ingestion_job = CdeRunJobOperator(
        task_id="run_ai_news_ingestion",
        job_name="ragdemo_data_pipe_job",
        connection_id="awc-cde",
        wait=True,
    )

    success_operator = PythonOperator(
        task_id="success_operator",
        python_callable=log_success,
    )

    trigger_ingestion_job >> success_operator
