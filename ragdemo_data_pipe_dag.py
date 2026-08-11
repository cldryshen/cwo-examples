from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from cloudera.airflow.providers.operators.cde import CdeRunJobOperator

# Default task settings
default_args = {
    "owner": "cde-data-engineer",
    "depends_on_past": False,
    "start_date": datetime(2026, 8, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# Simple Python success callback function
def log_success():
    print("Data ingestion and indexing completed successfully!")


# Define the Airflow DAG
with DAG(
    dag_id="ai_news_hourly_ingestion_dag",
    default_args=default_args,
    description="Hourly pipeline to scrape tech news, embed with Bedrock Titan, and store in S3",
    schedule_interval="0 * * * *",  # Runs at the start of every hour
    catchup=False,
    max_active_runs=1,
) as dag:

    # Task 1: Trigger CDE Ingestion Job
    trigger_ingestion_job = CdeRunJobOperator(
        task_id="run_ai_news_ingestion",
        job_name="ragdemo_data_pipe_job",  # Must match your CDE job name,
        connection_id="awc-cde",
        wait=True,        
    )

    # Task 2: Python Success Task
    pipeline_success_notification = PythonOperator(
        task_id="pipeline_success_log",
        python_callable=log_success,
    )

    # Execution flow: Run CDE Job -> Run Success Logger on success
    trigger_ingestion_job >> pipeline_success_notification
