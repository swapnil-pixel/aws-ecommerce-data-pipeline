output "landing_root" {
  description = "Pass to the jobs as landing_root."
  value       = "s3://${aws_s3_bucket.landing.id}"
}

output "catalog" {
  value = databricks_catalog.ecom.name
}

output "iam_role_arn" {
  value = aws_iam_role.uc_access.arn
}

output "alerts_topic_arn" {
  value = aws_sns_topic.alerts.arn
}

output "landing_bucket" {
  description = "Bucket name, for the Airflow EC2 user data and the GitHub variable V2_ECOM_BUCKET."
  value       = aws_s3_bucket.landing.id
}

output "airflow_instance_profile" {
  description = "Pick this as 'IAM instance profile' when launching the Airflow EC2."
  value       = var.create_airflow_role && var.airflow_role_name != "" ? aws_iam_instance_profile.airflow[0].name : var.airflow_role_name
}

output "github_deploy_role_arn" {
  description = "Put this in the GitHub variable V2_AWS_DEPLOY_ROLE_ARN."
  value       = var.github_repo != "" ? aws_iam_role.github_deploy[0].arn : ""
}
