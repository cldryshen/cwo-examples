"""A manually triggered demonstration DAG with two no-op tasks."""

from __future__ import annotations

import pendulum
from airflow.sdk import DAG, task


@task(task_id="first_no_op")
def first_no_op():
    pass


@task(task_id="second_no_op")
def second_no_op():
    pass


with DAG(
    dag_id="dummy_demo_dag",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
):
    first_no_op() >> second_no_op()
