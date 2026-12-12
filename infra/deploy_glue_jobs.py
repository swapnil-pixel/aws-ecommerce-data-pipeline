"""
Creates or updates the two Glue jobs from code. Run by GitHub Actions on every
push, after the scripts are uploaded to s3://BUCKET/scripts/glue_jobs/.

    python infra/deploy_glue_jobs.py --bucket YOUR_BUCKET_NAME

The job definitions live here, in Git, so a change to workers, timeout or
arguments is reviewed and deployed like any other code change.
"""

import argparse

import boto3

GLUE_ROLE_NAME = "ecom-glue-service-role"
TAGS = {"Project": "ecom-pipeline"}


def job_definitions(bucket: str, role_arn: str) -> dict:
    common_args = {
        "--BUCKET": bucket,
        "--INGEST_DATE": "2026-12-10",  # default only; Airflow passes the real date
        "--job-language": "python",
        "--enable-metrics": "true",
        "--enable-continuous-cloudwatch-log": "true",
        "--enable-spark-ui": "true",
        "--spark-event-logs-path": f"s3://{bucket}/spark-logs/",
        "--TempDir": f"s3://{bucket}/temp/",
    }

    def job(script: str, description: str, max_concurrent: int, extra_args: dict) -> dict:
        return {
            "Description": description,
            "Role": role_arn,
            "Command": {
                "Name": "glueetl",
                "ScriptLocation": f"s3://{bucket}/scripts/glue_jobs/{script}",
                "PythonVersion": "3",
            },
            "DefaultArguments": {**common_args, **extra_args},
            "ExecutionProperty": {"MaxConcurrentRuns": max_concurrent},
            "GlueVersion": "5.0",
            "WorkerType": "G.1X",
            "NumberOfWorkers": 2,
            "Timeout": 30,
            "MaxRetries": 0,  # Airflow owns retries
        }

    return {
        "ecom_raw_to_processed": job(
            "raw_to_processed.py",
            "Raw JSON/CSV -> validated, de-duplicated Parquet (processed layer)",
            3, {}),
        "ecom_processed_to_curated": job(
            "processed_to_curated.py",
            "Processed Parquet -> Iceberg star schema (curated layer)",
            1,  # SCD Type 2 must load days one at a time
            {"--datalake-formats": "iceberg"}),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--region", default="ap-southeast-2")
    args = parser.parse_args()

    account = boto3.client("sts").get_caller_identity()["Account"]
    role_arn = f"arn:aws:iam::{account}:role/{GLUE_ROLE_NAME}"
    glue = boto3.client("glue", region_name=args.region)

    for name, definition in job_definitions(args.bucket, role_arn).items():
        try:
            glue.get_job(JobName=name)
            glue.update_job(JobName=name, JobUpdate=definition)
            print(f"updated {name}")
        except glue.exceptions.EntityNotFoundException:
            glue.create_job(Name=name, Tags=TAGS, **definition)
            print(f"created {name}")


if __name__ == "__main__":
    main()
