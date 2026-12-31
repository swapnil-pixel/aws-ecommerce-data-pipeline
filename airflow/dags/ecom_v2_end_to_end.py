"""
v2: the whole demo with ONE click. Generate the source data, then run the pipeline for
every day, one at a time, oldest first.

    start           marks the beginning (does nothing)
    generate_data   starts the Databricks job ecom_generate_source_data_dev with the
                    dates, volume and demo mode below, and waits until it finishes
    list_dates      turns start_date .. end_date into a list, one item per day
    run_day[0..n]   starts ecom_daily_pipeline_dev once per day, in date order,
                    each waiting for the one before (customer history needs date order)
    email_success   emails "SUCCESS" through SNS when every task above succeeded
    end             marks the end (does nothing)
    email_failure   emails "FAILED" through SNS as soon as one task failed

Trigger with "Trigger DAG w/ config"; the defaults make the 4-day demo:
    {"start_date": "2026-12-10", "end_date": "2026-12-13", "orders_per_day": "100", "demo": "true"}

Run it on an empty setup (or after tools/reset_dev.py): the pipeline refuses to load a day
older than the last day it already loaded.
Needs: the Databricks provider and the connection databricks_default (workspace URL + token).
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

# Job names as deployed by the Asset Bundle (set as Airflow Variables by docker-compose)
GENERATOR_JOB = Variable.get("ecom_v2_generator_job_name", default_var="ecom_generate_source_data_dev")
PIPELINE_JOB = Variable.get("ecom_v2_job_name", default_var="ecom_daily_pipeline_dev")

with DAG(
    dag_id="ecom_v2_end_to_end",
    description="v2: generate the data, then run the Databricks pipeline for each day, oldest first",
    start_date=datetime(2026, 12, 1),
    schedule=None,                  # only when you press Trigger
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param("2026-12-10", type="string", title="First day"),
        "end_date": Param("2026-12-13", type="string", title="Last day"),
        "orders_per_day": Param("100", type="string", title="Orders per day"),
        "demo": Param("true", type="string", enum=["true", "false"], title="Demo mode (small data, every CDC case)"),
    },
    tags=["ecom", "v2", "databricks", "demo"],
) as dag:
    start = EmptyOperator(task_id="start")

    # 1. The shop sends its files: one Databricks run writes every day's files + manifests to S3
    generate_data = DatabricksRunNowOperator(
        task_id="generate_data",
        databricks_conn_id="databricks_default",
        job_name=GENERATOR_JOB,
        job_parameters={
            "start_date": "{{ params.start_date }}",
            "end_date": "{{ params.end_date }}",
            "orders_per_day": "{{ params.orders_per_day }}",
            "demo": "{{ params.demo }}",
        },
        wait_for_termination=True,
        polling_period_seconds=30,
        retries=0,
    )

    # 2. One item per day: [{"ingest_date": "2026-12-10"}, {"ingest_date": "2026-12-11"}, ...]
    @task
    def list_dates(params=None) -> list:
        first = date.fromisoformat(params["start_date"])
        last = date.fromisoformat(params["end_date"])
        if last < first:
            raise ValueError("end_date is before start_date")
        days = []
        for i in range((last - first).days + 1):
            days.append({"ingest_date": (first + timedelta(days=i)).isoformat()})
        return days

    dates = list_dates()

    # 3. One pipeline run per day. max_active_tis_per_dagrun=1: one at a time, in list order
    run_day = DatabricksRunNowOperator.partial(
        task_id="run_day",
        databricks_conn_id="databricks_default",
        job_name=PIPELINE_JOB,
        wait_for_termination=True,
        polling_period_seconds=30,
        max_active_tis_per_dagrun=1,
        retries=0,
    ).expand(job_parameters=dates)

    # 4. Emails: success only when everything succeeded, failure as soon as one task failed
    email_success = PythonOperator(task_id="email_success", python_callable=notify.email_success)
    email_failure = PythonOperator(task_id="email_failure", python_callable=notify.email_failure,
                                   trigger_rule="one_failed")

    end = EmptyOperator(task_id="end")

    # the days start only after the data exists
    start >> [generate_data, dates]
    generate_data >> run_day
    run_day >> email_success >> end
    [generate_data, dates, run_day] >> email_failure
