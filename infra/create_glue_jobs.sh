#!/usr/bin/env bash
# CLI alternative to creating the two Glue jobs in the console.
# Run from the repo root (for example in AWS CloudShell):
#     bash infra/create_glue_jobs.sh YOUR_BUCKET_NAME
set -euo pipefail

BUCKET="${1:?usage: bash infra/create_glue_jobs.sh YOUR_BUCKET_NAME}"
REGION="${AWS_REGION:-us-east-1}"
ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/ecom-glue-service-role"

echo "Uploading scripts to s3://${BUCKET}/scripts/"
aws s3 cp glue_jobs/raw_to_processed.py     "s3://${BUCKET}/scripts/raw_to_processed.py"
aws s3 cp glue_jobs/processed_to_curated.py "s3://${BUCKET}/scripts/processed_to_curated.py"

COMMON_ARGS="\"--BUCKET\":\"${BUCKET}\",\"--INGEST_DATE\":\"2026-12-01\",\"--job-language\":\"python\",\"--enable-metrics\":\"true\",\"--enable-continuous-cloudwatch-log\":\"true\",\"--enable-spark-ui\":\"true\",\"--spark-event-logs-path\":\"s3://${BUCKET}/spark-logs/\",\"--TempDir\":\"s3://${BUCKET}/temp/\""

echo "Creating ecom_raw_to_processed"
aws glue create-job --region "$REGION" \
  --name ecom_raw_to_processed \
  --role "$ROLE_ARN" \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --timeout 30 --max-retries 0 \
  --execution-property MaxConcurrentRuns=3 \
  --command "Name=glueetl,ScriptLocation=s3://${BUCKET}/scripts/raw_to_processed.py,PythonVersion=3" \
  --default-arguments "{${COMMON_ARGS}}"

echo "Creating ecom_processed_to_curated"
aws glue create-job --region "$REGION" \
  --name ecom_processed_to_curated \
  --role "$ROLE_ARN" \
  --glue-version 5.0 --worker-type G.1X --number-of-workers 2 \
  --timeout 30 --max-retries 0 \
  --execution-property MaxConcurrentRuns=1 \
  --command "Name=glueetl,ScriptLocation=s3://${BUCKET}/scripts/processed_to_curated.py,PythonVersion=3" \
  --default-arguments "{${COMMON_ARGS},\"--datalake-formats\":\"iceberg\"}"

echo "Done. Run a job with:"
echo "  aws glue start-job-run --job-name ecom_raw_to_processed --arguments '{\"--INGEST_DATE\":\"2026-12-01\"}'"
