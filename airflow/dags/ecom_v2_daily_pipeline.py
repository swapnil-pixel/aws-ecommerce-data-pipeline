"""
v2: daily pipeline on Databricks, orchestrated by Airflow. Processes ONE day.

    start                  marks the beginning (does nothing)
    wait_for_manifest      S3 sensor: the day's delivery is complete when its manifest exists
    run_databricks_job     triggers the Databricks job ecom_daily_pipeline_<env> (6 tasks) and waits
    email_success          emails "SUCCESS" through SNS when both tasks above succeeded
    end                    marks the end (does nothing)
    email_failure          emails "FAILED" through SNS as soon as one task failed

Started every day by the DAG ecom_v2_generate_daily (with the day it generated), or by hand
with "Trigger DAG w/ config" and an ingest_date (empty = yesterday, UTC).
Needs: the Airflow Databricks provider, a `databricks_default` connection (workspace URL + token),
and Airflow Variables ecom_v2_landing_bucket, ecom_v2_alerts_topic_arn (optional), ecom_v2_job_name.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

import ecom_v2_notify as notify

LANDING_BUCKET = Variable.get("ecom_v2_landing_bucket", default_var="ecom-landing-dev-4821")
JOB_NAME = Variable.get("ecom_v2_job_name", default_var="ecom_daily_pipeline_dev")
# the day to process: the date given when triggering, or yesterday (Airflow fills this in at run time)
INGEST_DATE = "{{ params.ingest_date or macros.ds_add(ds, -1) }}"

with DAG(
    dag_id="ecom_v2_daily_pipeline",
    description="v2: S3 manifest -> Databricks job (bronze to gold, DQ, reconciliation) -> email",
    start_date=datetime(2026, 12, 1),
    schedule=None,                  # started by ecom_v2_generate_daily, or by hand
    catchup=False,
    max_active_runs=1,              # days never overlap
    params={"ingest_date": Param(None, type=["null", "string"], title="Ingest date (YYYY-MM-DD)",
                                 description="Day to process. Leave empty for yesterday (UTC).")},
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ecom", "v2", "databricks"],
) as dag:
    start = EmptyOperator(task_id="start")

    wait_for_manifest = S3KeySensor(
        task_id="wait_for_manifest",
        bucket_name=LANDING_BUCKET,
        bucket_key=f"control/manifests/ingest_date={INGEST_DATE}/manifest.json",
        aws_conn_id="aws_default",
        mode="reschedule", poke_interval=60, timeout=2 * 60 * 60, retries=0,
    )

    run_databricks_job = DatabricksRunNowOperator(
        task_id="run_databricks_job",
        databricks_conn_id="databricks_default",
        job_name=JOB_NAME,
        job_parameters={"ingest_date": INGEST_DATE},
        wait_for_termination=True,
        polling_period_seconds=30,
        retries=0,                  # a failed DQ check is a data problem: retrying will not fix it
    )

    # runs only when everything before it succeeded (the default trigger rule)
    email_success = PythonOperator(task_id="email_success", python_callable=notify.email_success)

    # runs as soon as one of its upstream tasks failed; skipped when all succeeded
    email_failure = PythonOperator(task_id="email_failure", python_callable=notify.email_failure,
                                   trigger_rule="one_failed")

    end = EmptyOperator(task_id="end")

    start >> wait_for_manifest >> run_databricks_job >> email_success >> end
    [wait_for_manifest, run_databricks_job] >> email_failure
