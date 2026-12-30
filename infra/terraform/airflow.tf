# The Airflow EC2's permissions.
#
# create_airflow_role = true  (a new setup): Terraform creates the role airflow_role_name,
#   its instance profile (what you pick when launching the EC2) and Session Manager access.
# create_airflow_role = false (the role already exists): Terraform only adds the policy below to it.
# airflow_role_name = "" : skip everything in this file.

locals {
  airflow_enabled = var.airflow_role_name != ""
  airflow_role    = var.create_airflow_role && local.airflow_enabled ? aws_iam_role.airflow[0].name : var.airflow_role_name
}

resource "aws_iam_role" "airflow" {
  count = var.create_airflow_role && local.airflow_enabled ? 1 : 0
  name  = var.airflow_role_name
  # only EC2 machines may use this role
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
}

# Lets you open a terminal on the EC2 from the AWS console (Session Manager): no SSH key, no port 22
resource "aws_iam_role_policy_attachment" "airflow_ssm" {
  count      = var.create_airflow_role && local.airflow_enabled ? 1 : 0
  role       = aws_iam_role.airflow[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# The "instance profile" is the box that carries the role onto an EC2 machine
resource "aws_iam_instance_profile" "airflow" {
  count = var.create_airflow_role && local.airflow_enabled ? 1 : 0
  name  = var.airflow_role_name
  role  = aws_iam_role.airflow[0].name
}

# What Airflow on the EC2 may do: read its DAGs, see the manifests (S3 sensor), send alerts (SNS)
resource "aws_iam_role_policy" "airflow_v2" {
  count = local.airflow_enabled ? 1 : 0
  name  = "ecom-v2-airflow-access-${var.env}"
  role  = local.airflow_role
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "ListLandingBucket", Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.landing.arn },
      { Sid = "ReadAirflowCode", Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.landing.arn}/scripts/airflow/*" },
      { Sid = "ReadManifests", Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.landing.arn}/control/*" },
      { Sid = "PublishAlerts", Effect = "Allow", Action = ["sns:Publish"], Resource = aws_sns_topic.alerts.arn }
    ]
  })
}
