#!/usr/bin/env bash
# Deletes everything this project created, so AWS stops charging.
# Run in AWS CloudShell:  bash infra/cleanup.sh YOUR_BUCKET_NAME
# Terminate the EC2 instance in the console first (see the guide).
set -uo pipefail

BUCKET="${1:?usage: bash infra/cleanup.sh YOUR_BUCKET_NAME}"
read -r -p "This deletes bucket ${BUCKET}, the Glue jobs, crawler, databases and IAM roles. Type YES: " ok
[ "$ok" = "YES" ] || { echo "Cancelled"; exit 1; }

aws glue delete-job --job-name ecom_raw_to_processed
aws glue delete-job --job-name ecom_processed_to_curated
aws glue delete-crawler --name ecom_raw_crawler
for db in ecom_raw ecom_processed ecom_curated; do aws glue delete-database --name "$db"; done

aws s3 rm "s3://${BUCKET}" --recursive
aws s3api list-object-versions --bucket "$BUCKET" --output json --query '{Objects: Versions[].{Key:Key,VersionId:VersionId}}' > /tmp/v.json 2>/dev/null \
  && grep -q Key /tmp/v.json && aws s3api delete-objects --bucket "$BUCKET" --delete file:///tmp/v.json >/dev/null
aws s3api list-object-versions --bucket "$BUCKET" --output json --query '{Objects: DeleteMarkers[].{Key:Key,VersionId:VersionId}}' > /tmp/m.json 2>/dev/null \
  && grep -q Key /tmp/m.json && aws s3api delete-objects --bucket "$BUCKET" --delete file:///tmp/m.json >/dev/null
aws s3 rb "s3://${BUCKET}"

for role in ecom-glue-service-role ecom-airflow-ec2-role; do
  for p in $(aws iam list-attached-role-policies --role-name "$role" --query 'AttachedPolicies[].PolicyArn' --output text 2>/dev/null); do
    aws iam detach-role-policy --role-name "$role" --policy-arn "$p"
  done
  for p in $(aws iam list-role-policies --role-name "$role" --query 'PolicyNames[]' --output text 2>/dev/null); do
    aws iam delete-role-policy --role-name "$role" --policy-name "$p"
  done
  aws iam remove-role-from-instance-profile --instance-profile-name "$role" --role-name "$role" 2>/dev/null
  aws iam delete-instance-profile --instance-profile-name "$role" 2>/dev/null
  aws iam delete-role --role-name "$role"
done
echo "Cleanup finished. Check Billing > Bills tomorrow to confirm charges stopped."
