"""
ecom_daily_pipeline

On-demand batch pipeline for the e-commerce data lake:

    wait_for_source_export  ->  raw_to_processed  ->  processed_to_curated  ->  data_quality_checks
    (S3 sensor: waits for       (Glue job 1)          (Glue job 2, Iceberg)     (Athena SQL)
     the day's manifest)

The source system delivers the raw files to S3 and writes
control/manifests/ingest_date=YYYY-MM-DD/manifest.json last. The sensor
waits for that manifest, so Glue never starts on a half-delivered export.
In this project the delivery is simulated: run the Lambda
ecom-source-data-generator by hand (it is not part of the pipeline).

The DAG has no schedule: it runs only when triggered from the Airflow UI
(Trigger DAG, or Trigger DAG w/ config to choose the date).
Each run processes ONE ingest date:
  - the "ingest_date" parameter (YYYY-MM-DD) if you fill it in, otherwise
  - yesterday (UTC), which is also the Lambda's default delivery date.
If the manifest for that date does not arrive within 1 hour, the run fails
with a clear message in the sensor log.
Every step is idempotent, so re-running a date is safe. Load dates in order
(oldest first): the SCD Type 2 customer history is built day by day.

Deployment: GitHub Actions copies this file to s3://BUCKET/scripts/airflow/dags/,
and the dag-sync container on EC2 pulls it into the dags folder within a minute.

Settings come from Airflow Variables, set as environment variables in
docker-compose.yml (AIRFLOW_VAR_ECOM_BUCKET, AIRFLOW_VAR_AWS_REGION).
AWS credentials come from the EC2 instance role; no keys are stored.
"""

import time
from datetime import datetime, timedelta

import boto3
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

BUCKET = Variable.get("ecom_bucket", default_var="YOUR_BUCKET_NAME")
REGION = Variable.get("aws_region", default_var="ap-southeast-2")
ATHENA_OUTPUT = f"s3://{BUCKET}/athena-results/airflow/"

# The date this run processes: the trigger parameter, or yesterday (UTC).
INGEST_DATE = "{{ params.ingest_date or macros.ds_add(ds, -1) }}"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}


# --------------------------------------------------------------------------
# Task callables
# --------------------------------------------------------------------------
def run_athena_query(sql: str) -> list:
    """Run one Athena query, wait for it, return the result rows (no header)."""
    athena = boto3.client("athena", region_name=REGION)
    qid = athena.start_query_execution(
        QueryString=sql,
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
    )["QueryExecutionId"]

    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    if status["State"] != "SUCCEEDED":
        raise AirflowException(f"Athena query failed: {status.get('StateChangeReason')}\n{sql}")

    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    return [[c.get("VarCharValue") for c in r["Data"]] for r in rows[1:]]


def data_quality_checks(ingest_date: str, **_) -> None:
    """Fail the run if the curated data breaks any rule."""
    checks = [
        # (name, SQL returning one number, rule)
        ("orders loaded for this ingest date",
         f"SELECT count(*) FROM ecom_curated.fact_orders WHERE ingest_date = DATE '{ingest_date}'",
         lambda n: n > 0),
        ("no duplicate order_id in fact_orders",
         "SELECT count(*) FROM (SELECT order_id FROM ecom_curated.fact_orders "
         "GROUP BY order_id HAVING count(*) > 1)",
         lambda n: n == 0),
        ("no null keys in fact_orders",
         "SELECT count(*) FROM ecom_curated.fact_orders "
         "WHERE order_id IS NULL OR customer_id IS NULL OR product_id IS NULL",
         lambda n: n == 0),
        ("no negative amounts",
         "SELECT count(*) FROM ecom_curated.fact_orders WHERE total_amount < 0",
         lambda n: n == 0),
        ("exactly one current row per customer",
         "SELECT count(*) FROM (SELECT customer_id FROM ecom_curated.dim_customers "
         "WHERE is_current GROUP BY customer_id HAVING count(*) > 1)",
         lambda n: n == 0),
        ("every order has a known product",
         "SELECT count(*) FROM ecom_curated.fact_orders f "
         "LEFT JOIN ecom_curated.dim_products p ON f.product_id = p.product_id "
         "WHERE p.product_id IS NULL",
         lambda n: n == 0),
        ("daily aggregate exists for this date",
         f"SELECT count(*) FROM ecom_curated.agg_daily_sales WHERE order_date = DATE '{ingest_date}'",
         lambda n: n > 0),
    ]

    failed = []
    for name, sql, rule in checks:
        value = int(run_athena_query(sql)[0][0])
        ok = rule(value)
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {value}")
        if not ok:
            failed.append(name)

    if failed:
        raise AirflowException(f"Data quality checks failed: {failed}")


# --------------------------------------------------------------------------
# DAG
# --------------------------------------------------------------------------
with DAG(
    dag_id="ecom_daily_pipeline",
    description="On-demand e-commerce pipeline (manual trigger): S3 raw -> Glue -> Iceberg -> quality checks",
    start_date=datetime(2026, 12, 1),
    schedule=None,          # no schedule: triggered by hand from the UI
    catchup=False,
    max_active_runs=1,      # one date at a time; SCD Type 2 needs dates in order
    params={
        "ingest_date": Param(
            None,
            type=["null", "string"],
            title="Ingest date (YYYY-MM-DD)",
            description="Day to process. Leave empty for yesterday (UTC).",
        ),
    },
    default_args=default_args,
    tags=["ecommerce", "glue", "iceberg"],
) as dag:

    start = EmptyOperator(task_id="start")

    wait_for_export = S3KeySensor(
        task_id="wait_for_source_export",
        bucket_name=BUCKET,
        bucket_key="control/manifests/ingest_date=" + INGEST_DATE + "/manifest.json",
        aws_conn_id="aws_default",
        mode="reschedule",              # frees the worker slot between checks
        poke_interval=60,               # check every minute
        timeout=60 * 60,                # wait up to 1 hour for the delivery, then fail
        retries=0,
    )

    raw_to_processed = GlueJobOperator(
        task_id="raw_to_processed",
        job_name="ecom_raw_to_processed",
        script_args={"--INGEST_DATE": INGEST_DATE, "--BUCKET": BUCKET},
        region_name=REGION,
        wait_for_completion=True,
        verbose=False,
    )

    processed_to_curated = GlueJobOperator(
        task_id="processed_to_curated",
        job_name="ecom_processed_to_curated",
        script_args={"--INGEST_DATE": INGEST_DATE, "--BUCKET": BUCKET},
        region_name=REGION,
        wait_for_completion=True,
        verbose=False,
    )

    quality = PythonOperator(
        task_id="data_quality_checks",
        python_callable=data_quality_checks,
        op_kwargs={"ingest_date": INGEST_DATE},
    )

    end = EmptyOperator(task_id="end")

    start >> wait_for_export >> raw_to_processed >> processed_to_curated >> quality >> end
