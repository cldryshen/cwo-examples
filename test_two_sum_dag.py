from __future__ import annotations

from datetime import datetime
from typing import List, Tuple

from airflow import DAG
from airflow.operators.python import PythonOperator


def two_sum(nums: List[int], target: int) -> Tuple[int, int]:
    seen = {}
    for idx, value in enumerate(nums):
        complement = target - value
        if complement in seen:
            return seen[complement], idx
        seen[value] = idx
    raise ValueError("No two sum solution")


def run_two_sum() -> None:
    nums = [2, 7, 11, 15]
    target = 9
    i, j = two_sum(nums, target)
    print(f"nums={nums}, target={target}, indices=({i}, {j})")


with DAG(
    dag_id="test_two_sum_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@once",
    catchup=False,
    tags=["test", "two-sum"],
) as dag:
    PythonOperator(
        task_id="run_two_sum",
        python_callable=run_two_sum,
    )
