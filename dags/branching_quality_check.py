"""Branching DAG that chooses a quality path based on the logical date."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG


def choose_quality_path(**context):
    """Pick a branch so learners can see Airflow skip the unchosen task."""
    day_of_month = int(context["ds_nodash"][-2:])
    if day_of_month % 2 == 0:
        return "publish_quality_report"
    return "open_review_ticket"


def publish_quality_report(**context):
    print(f"Quality report passed for {context['ds']}. Publishing summary.")


def open_review_ticket(**context):
    print(f"Quality report needs review for {context['ds']}. Opening a ticket.")


with DAG(
    dag_id="branching_quality_check",
    description="A simple runtime branch using BranchPythonOperator.",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    default_args={
        "owner": "airflow-learning",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["learning", "branching", "python"],
) as dag:
    dag.doc_md = __doc__

    start = EmptyOperator(task_id="start")

    decide_quality_path = BranchPythonOperator(
        task_id="decide_quality_path",
        python_callable=choose_quality_path,
    )

    publish_report = PythonOperator(
        task_id="publish_quality_report",
        python_callable=publish_quality_report,
    )

    open_ticket = PythonOperator(
        task_id="open_review_ticket",
        python_callable=open_review_ticket,
    )

    finish = EmptyOperator(
        task_id="finish",
        trigger_rule="none_failed_min_one_success",
    )

    start >> decide_quality_path >> [publish_report, open_ticket] >> finish
