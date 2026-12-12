"""
ecom_daily_pipeline

Daily batch pipeline for the e-commerce data lake:

    extract_to_raw  ->  raw_to_processed  ->  processed_to_curated  ->  data_quality_checks
    (Python: source     (Glue job 1)          (Glue job 2, Iceberg)     (Athena SQL)
     export to S3)

Each run processes one ingest date = the run's logical date ({{ ds }}).
Every step is idempotent, so retries and backfills are safe.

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
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

BUCKET = Variable.get("ecom_bucket", default_var="YOUR_BUCKET_NAME")
REGION = Variable.get("aws_region", default_var="us-east-1")
ATHENA_OUTPUT = f"s3://{BUCKET}/athena-results/airflow/"

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=45),
}


# --------------------------------------------------------------------------
# Task callables
# --------------------------------------------------------------------------
def extract_to_raw(ds: str, **_) -> None:
    """Pull the day's export from the 'source system' and land it in raw/."""
    from data_generator.generate_data import generate_for_date, parse_date

    files = generate_for_date(parse_date(ds), bucket=BUCKET, region=REGION)
    print(f"Landed {len(files)} files for {ds} in s3://{BUCKET}/raw/")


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


def data_quality_checks(ds: str, **_) -> None:
    """Fail the run if the curated data breaks any rule."""
    checks = [
        # (name, SQL returning one number, rule)
        ("orders loaded for this ingest date",
         f"SELECT count(*) FROM ecom_curated.fact_orders WHERE ingest_date = DATE '{ds}'",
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
         f"SELECT count(*) FROM ecom_curated.agg_daily_sales WHERE order_date = DATE '{ds}'",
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
    description="Daily e-commerce pipeline: S3 raw -> Glue -> Iceberg -> quality checks",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,          # turn on for automatic backfill of missed days
    max_active_runs=1,      # SCD Type 2 needs days loaded in order
    default_args=default_args,
    tags=["ecommerce", "glue", "iceberg"],
) as dag:

    start = EmptyOperator(task_id="start")

    extract = PythonOperator(
        task_id="extract_to_raw",
        python_callable=extract_to_raw,
    )

    raw_to_processed = GlueJobOperator(
        task_id="raw_to_processed",
        job_name="ecom_raw_to_processed",
        script_args={"--INGEST_DATE": "{{ ds }}", "--BUCKET": BUCKET},
        region_name=REGION,
        wait_for_completion=True,
        verbose=False,
    )

    processed_to_curated = GlueJobOperator(
        task_id="processed_to_curated",
        job_name="ecom_processed_to_curated",
        script_args={"--INGEST_DATE": "{{ ds }}", "--BUCKET": BUCKET},
        region_name=REGION,
        wait_for_completion=True,
        verbose=False,
    )

    quality = PythonOperator(
        task_id="data_quality_checks",
        python_callable=data_quality_checks,
    )

    end = EmptyOperator(task_id="end")

    start >> extract >> raw_to_processed >> processed_to_curated >> quality >> end
