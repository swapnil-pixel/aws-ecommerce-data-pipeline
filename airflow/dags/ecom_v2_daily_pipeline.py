"""
v2: daily pipeline on Databricks, orchestrated by Airflow.

    wait_for_manifest      S3 sensor: the day's delivery is complete when its manifest exists
    run_databricks_job     triggers the Databricks job ecom_daily_pipeline_<env> (6 tasks) and waits
    on failure             publishes an alert to the SNS topic

Trigger by hand with "Trigger DAG w/ config" and an ingest_date (empty = yesterday, UTC).
Needs: the Airflow Databricks provider, a `databricks_default` connection (workspace URL + token),
and Airflow Variables ecom_v2_landing_bucket, ecom_v2_alerts_topic_arn (optional), ecom_v2_job_name.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

LANDING_BUCKET = Variable.get("ecom_v2_landing_bucket", default_var="ecom-landing-dev-4821")
ALERTS_TOPIC = Variable.get("ecom_v2_alerts_topic_arn", default_var="")
JOB_NAME = Variable.get("ecom_v2_job_name", default_var="ecom_daily_pipeline_dev")
REGION = Variable.get("aws_region", default_var="ap-southeast-2")
# the day to process: the date typed when triggering, or yesterday (Airflow fills this in at run time)
INGEST_DATE = "{{ params.ingest_date or macros.ds_add(ds, -1) }}"


def alert_on_failure(context):
    """Airflow calls this when a task fails: send an e-mail-style alert through SNS (if a topic is set)."""
    if not ALERTS_TOPIC:
        return
    import boto3
    ti = context["task_instance"]
    boto3.client("sns", region_name=REGION).publish(
        TopicArn=ALERTS_TOPIC,
        Subject=f"[ecom v2] {ti.dag_id}.{ti.task_id} failed",
        Message=f"DAG {ti.dag_id}, task {ti.task_id}, run {context['run_id']}\n"
                f"ingest_date {context['params'].get('ingest_date') or 'yesterday'}\nLog: {ti.log_url}")


with DAG(
    dag_id="ecom_v2_daily_pipeline",
    description="v2: S3 manifest -> Databricks job (bronze to gold, DQ, reconciliation)",
    start_date=datetime(2026, 12, 1),
    schedule=None,                  # manual for now; "0 3 * * *" for a daily 03:00 UTC run
    catchup=False,
    max_active_runs=1,              # days never overlap
    params={"ingest_date": Param(None, type=["null", "string"], title="Ingest date (YYYY-MM-DD)",
                                 description="Day to process. Leave empty for yesterday (UTC).")},
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "on_failure_callback": alert_on_failure},
    tags=["ecom", "v2", "databricks"],
) as dag:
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
    wait_for_manifest >> run_databricks_job
