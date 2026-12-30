"""
v2: backfill several days, ONE AT A TIME, OLDEST FIRST (customer history depends on order).

Trigger with config {"start_date": "2026-12-10", "end_date": "2026-12-15"}.
Each date runs the same Databricks job as the daily DAG. A failed date stops the rest;
after the fix, trigger again from that date (days already done are safe to re-run).
"""
from datetime import date, datetime, timedelta

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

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

    @task
    def list_dates(params=None) -> list:
        """Turn the start and end date into a list, one item per day, oldest first:
        [{"ingest_date": "2026-12-10"}, {"ingest_date": "2026-12-11"}, ...]"""
        first = date.fromisoformat(params["start_date"])
        last = date.fromisoformat(params["end_date"])
        if last < first:
            raise ValueError("end_date is before start_date")
        return [{"ingest_date": (first + timedelta(days=i)).isoformat()} for i in range((last - first).days + 1)]

    # one Databricks run per date from list_dates (dynamic task mapping),
    # max_active_tis_per_dagrun=1 = one at a time
    DatabricksRunNowOperator.partial(
        task_id="run_day",
        databricks_conn_id="databricks_default",
        job_name=JOB_NAME,
        wait_for_termination=True,
        polling_period_seconds=30,
        max_active_tis_per_dagrun=1,   # one day at a time, in list order
        retries=0,
    ).expand(job_parameters=list_dates())
