# Lets the existing Airflow EC2 role see the v2 manifests (S3 sensor) and send alerts (SNS).
resource "aws_iam_role_policy" "airflow_v2" {
  count = var.airflow_role_name == "" ? 0 : 1
  name  = "ecom-v2-airflow-access-${var.env}"
  role  = var.airflow_role_name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "ListLandingBucket", Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.landing.arn },
      { Sid = "ReadManifests", Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.landing.arn}/control/*" },
      { Sid = "PublishAlerts", Effect = "Allow", Action = ["sns:Publish"], Resource = aws_sns_topic.alerts.arn }
    ]
  })
}
