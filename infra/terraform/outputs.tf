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
