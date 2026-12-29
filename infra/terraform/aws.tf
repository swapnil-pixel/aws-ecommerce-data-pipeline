data "aws_caller_identity" "me" {}

locals {
  bucket    = "ecom-landing-${var.env}-${var.bucket_suffix}"
  role_name = "ecom-databricks-s3-access-${var.env}"
  role_arn  = "arn:aws:iam::${data.aws_caller_identity.me.account_id}:role/${local.role_name}"
  # The Unity Catalog service role that Databricks uses on AWS (from the Databricks docs)
  uc_master_role = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
}

# ---------------------------------------------------------------- landing bucket
resource "aws_s3_bucket" "landing" {
  bucket        = local.bucket
  force_destroy = true # lets `terraform destroy` empty it: fine for a learning project
}

resource "aws_s3_bucket_public_access_block" "landing" {
  bucket                  = aws_s3_bucket.landing.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "landing" {
  bucket = aws_s3_bucket.landing.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "landing" {
  bucket = aws_s3_bucket.landing.id
  rule {
    id     = "expire-old-landing-files"
    status = "Enabled"
    filter { prefix = "landing/" }
    expiration { days = var.landing_retention_days }
  }
}

# ---------------------------------------------------------------- IAM role for Unity Catalog
# Trusted by Databricks' Unity Catalog role (with our storage credential's external ID)
# and by itself (Databricks requires the role to be self-assuming).
data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = [local.uc_master_role]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [databricks_storage_credential.landing.aws_iam_role[0].external_id]
    }
  }
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${data.aws_caller_identity.me.account_id}:root"]
    }
    condition {
      test     = "ArnEquals"
      variable = "aws:PrincipalArn"
      values   = [local.role_arn]
    }
  }
}

resource "aws_iam_role" "uc_access" {
  name               = local.role_name
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

data "aws_iam_policy_document" "bucket_access" {
  statement {
    sid       = "ReadWriteTheLandingBucketOnly"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.landing.arn}/*"]
  }
  statement {
    sid       = "ListTheLandingBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.landing.arn]
  }
  statement {
    sid       = "SelfAssume"
    actions   = ["sts:AssumeRole"]
    resources = [local.role_arn]
  }
}

resource "aws_iam_role_policy" "uc_access" {
  name   = "ecom-landing-bucket-access"
  role   = aws_iam_role.uc_access.id
  policy = data.aws_iam_policy_document.bucket_access.json
}

# IAM changes take a few seconds to reach everywhere; wait before Databricks validates them
resource "time_sleep" "iam_propagation" {
  depends_on      = [aws_iam_role_policy.uc_access]
  create_duration = "30s"
}

# ---------------------------------------------------------------- alerts
resource "aws_sns_topic" "alerts" {
  name = "ecom-pipeline-alerts-${var.env}"
}

resource "aws_sns_topic_subscription" "email" {
  count     = var.alert_email == "" ? 0 : 1
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}
