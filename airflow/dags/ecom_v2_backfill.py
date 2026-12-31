"""
v2: backfill several days, ONE AT A TIME, OLDEST FIRST (customer history depends on order).

    start           marks the beginning (does nothing)
    list_dates      turns start_date .. end_date into a list, one item per day
    run_day[0..n]   runs the Databricks job ecom_daily_pipeline_dev once per day, in order
    email_success   emails "SUCCESS" through SNS when every task above succeeded
    end             marks the end (does nothing)
    email_failure   emails "FAILED" through SNS as soon as one task failed

Trigger with config {"start_date": "2026-12-10", "end_date": "2026-12-15"}.
Each date runs the same Databricks job as the daily DAG; the files must already be in S3.
A failed date stops the rest; after the fix, trigger again from that date.
"""
from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

import ecom_v2_notify as notify

JOB_NAME = Variable.get("ecom_v2_job_name", default_var="ecom_daily_pipeline_dev")

with DAG(
    dag_id="ecom_v2_backfill",
    description="v2: run the Databricks pipeline for a range of dates, oldest first",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"start_date": Param("2026-12-10", type="string", title="First date"),
            "end_date": Param("2026-12-12", type="string", title="Last date")},
    tags=["ecom", "v2", "databricks", "backfill"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task
    def list_dates(params=None) -> list:
        """Turn the start and end date into a list, one item per day, oldest first:
        [{"ingest_date": "2026-12-10"}, {"ingest_date": "2026-12-11"}, ...]"""
        first = date.fromisoformat(params["start_date"])
        last = date.fromisoformat(params["end_date"])
        if last < first:
            raise ValueError("end_date is before start_date")
        days = []
        for i in range((last - first).days + 1):
            days.append({"ingest_date": (first + timedelta(days=i)).isoformat()})
        return days

    dates = list_dates()

    # one Databricks run per date from list_dates (dynamic task mapping),
    # max_active_tis_per_dagrun=1 = one at a time
    run_day = DatabricksRunNowOperator.partial(
        task_id="run_day",
        databricks_conn_id="databricks_default",
        job_name=JOB_NAME,
        wait_for_termination=True,
        polling_period_seconds=30,
        max_active_tis_per_dagrun=1,   # one day at a time, in list order
        retries=0,
    ).expand(job_parameters=dates)

    email_success = PythonOperator(task_id="email_success", python_callable=notify.email_success)
    email_failure = PythonOperator(task_id="email_failure", python_callable=notify.email_failure,
                                   trigger_rule="one_failed")
    end = EmptyOperator(task_id="end")

    start >> dates
    run_day >> email_success >> end
    [dates, run_day] >> email_failure
