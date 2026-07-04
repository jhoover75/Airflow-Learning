"""Introductory DAG for learning the basic Airflow task model.

This DAG mixes a few common operators:
- EmptyOperator marks the beginning and end of the workflow.
- PythonOperator runs a normal Python callable.
- BashOperator shows how Airflow templates runtime values into commands.
"""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def greet_airflow(**context):
    """Print a small greeting and return a value Airflow stores as XCom."""
    logical_date = context["logical_date"].to_date_string()
    message = f"Hello from Airflow. This run's logical date is {logical_date}."
    print(message)
    return {"message": message}


with DAG(
    dag_id="hello_airflow",
    description="A first DAG with Python, Bash, templating, and dependencies.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    default_args={
        "owner": "airflow-learning",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["learning", "intro"],
) as dag:
    dag.doc_md = __doc__

    start = EmptyOperator(task_id="start")

    hello_python = PythonOperator(
        task_id="hello_python",
        python_callable=greet_airflow,
    )

    print_runtime_context = BashOperator(
        task_id="print_runtime_context",
        bash_command=(
            "echo 'DAG: {{ dag.dag_id }}' && "
            "echo 'Run ID: {{ run_id }}' && "
            "echo 'Logical date: {{ ds }}'"
        ),
    )

    finish = EmptyOperator(task_id="finish")

    start >> hello_python >> print_runtime_context >> finish
