"""
v2: the fake shop delivers ONE new day of data every day, then starts the daily pipeline.

    start              marks the beginning (does nothing)
    pick_next_day      finds the day to generate: the day AFTER the newest manifest in S3
                       (none yet = 2026-12-10). So the shop's calendar moves forward one day
                       per run, with no gaps, whatever today's real date is
    generate_day       starts the Databricks job ecom_generate_source_data_dev for that one day
                       (10 files + manifest land in S3) and waits until it finishes
    trigger_pipeline   starts the DAG ecom_v2_daily_pipeline with {"ingest_date": that day};
                       that DAG waits for the manifest, runs the 6 tasks and emails the result
    email_success      emails "SUCCESS" through SNS when every task above succeeded
    end                marks the end (does nothing)
    email_failure      emails "FAILED" through SNS as soon as one task failed

Runs by itself every day at 02:00 UTC (07:30 in India) once you switch it on in Airflow.
You can also trigger it by hand; set "day" to generate a specific date instead of the next one.
Scheduled runs use the volume in the Airflow Variables ecom_v2_daily_orders_per_day and
ecom_v2_daily_demo (defaults "100" and "true"); change them in Admin -> Variables.

Why "the next day" and not today's date: the pipeline builds customer history day by day,
and stops on purpose if a day deletes more than 2% of customers. Jumping from the demo's
last day straight to today would skip many days at once and trip that guard.
"""
from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

import ecom_v2_notify as notify

LANDING_BUCKET = Variable.get("ecom_v2_landing_bucket", default_var="ecom-landing-dev-4821")
GENERATOR_JOB = Variable.get("ecom_v2_generator_job_name", default_var="ecom_generate_source_data_dev")
# Volume of the daily automatic runs: change them in Airflow -> Admin -> Variables, no code change.
# ecom_v2_daily_orders_per_day: "100" (demo) ... "1000000" (big)
# ecom_v2_daily_demo:           "true" (about 100 customers) or "false" (full-size shop)
DAILY_ORDERS = Variable.get("ecom_v2_daily_orders_per_day", default_var="100")
DAILY_DEMO = Variable.get("ecom_v2_daily_demo", default_var="true")
FIRST_DAY = "2026-12-10"            # the shop's first day when S3 has no manifest yet
MANIFESTS = "control/manifests/"    # one folder per day: control/manifests/ingest_date=YYYY-MM-DD/

with DAG(
    dag_id="ecom_v2_generate_daily",
    description="v2: generate the next day of source data, then start ecom_v2_daily_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",           # every day at 02:00 UTC
    catchup=False,                  # switched on late? run once, not once per missed day
    max_active_runs=1,
    params={
        "day": Param("", type="string", title="Day to generate (YYYY-MM-DD)",
                     description="Leave empty for the day after the newest one in S3."),
        "orders_per_day": Param(DAILY_ORDERS, type="string", title="Orders per day"),
        "demo": Param(DAILY_DEMO, type="string", enum=["true", "false"], title="Demo mode (small data, every CDC case)"),
    },
    tags=["ecom", "v2", "databricks", "generator"],
) as dag:
    start = EmptyOperator(task_id="start")

    @task
    def pick_next_day(params=None) -> str:
        """The day to generate: the one typed when triggering, or the day after the newest manifest."""
        if params.get("day"):
            date.fromisoformat(params["day"])        # stops here if the date is not YYYY-MM-DD
            print("Day given when triggering: " + params["day"])
            return params["day"]

        # list the day folders under control/manifests/ in the landing bucket
        folders = S3Hook(aws_conn_id="aws_default").list_prefixes(
            bucket_name=LANDING_BUCKET, prefix=MANIFESTS, delimiter="/")
        days = []
        for folder in folders or []:
            # "control/manifests/ingest_date=2026-12-13/" -> "2026-12-13"
            text = folder.rstrip("/").split("ingest_date=")[-1]
            days.append(date.fromisoformat(text))

        if not days:
            print("No manifest in S3 yet: starting at " + FIRST_DAY)
            return FIRST_DAY
        newest = max(days)
        next_day = (newest + timedelta(days=1)).isoformat()
        print("Newest day in S3: " + newest.isoformat() + ", so this run generates " + next_day)
        return next_day

    day = pick_next_day()

    # the shop delivers that one day: start_date = end_date = the chosen day
    generate_day = DatabricksRunNowOperator(
        task_id="generate_day",
        databricks_conn_id="databricks_default",
        job_name=GENERATOR_JOB,
        job_parameters={
            "start_date": "{{ ti.xcom_pull(task_ids='pick_next_day') }}",
            "end_date": "{{ ti.xcom_pull(task_ids='pick_next_day') }}",
            "orders_per_day": "{{ params.orders_per_day }}",
            "demo": "{{ params.demo }}",
        },
        wait_for_termination=True,
        polling_period_seconds=30,
        retries=0,
    )

    # start the daily pipeline for the same day (it sends its own success or failure email)
    trigger_pipeline = TriggerDagRunOperator(
        task_id="trigger_pipeline",
        trigger_dag_id="ecom_v2_daily_pipeline",
        conf={"ingest_date": "{{ ti.xcom_pull(task_ids='pick_next_day') }}"},
        wait_for_completion=False,
    )

    email_success = PythonOperator(task_id="email_success", python_callable=notify.email_success)
    email_failure = PythonOperator(task_id="email_failure", python_callable=notify.email_failure,
                                   trigger_rule="one_failed")
    end = EmptyOperator(task_id="end")

    start >> day >> generate_day >> trigger_pipeline >> email_success >> end
    [day, generate_day, trigger_pipeline] >> email_failure
