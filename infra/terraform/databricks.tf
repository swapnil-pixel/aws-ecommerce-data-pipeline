locals {
  catalog = "ecom_${var.env}"
}

# The credential points at the IAM role by its (predictable) ARN; Databricks returns
# the external ID that the role's trust policy then requires.
resource "databricks_storage_credential" "landing" {
  name = "ecom_s3_cred_${var.env}"
  aws_iam_role {
    role_arn = local.role_arn
  }
  comment = "Managed by Terraform: access to ${local.bucket}"
}

resource "databricks_external_location" "landing" {
  name            = "ecom_landing_${var.env}"
  url             = "s3://${aws_s3_bucket.landing.id}/"
  credential_name = databricks_storage_credential.landing.name
  comment         = "Raw files from the generator, and the catalog's managed storage"
  force_destroy   = true
  depends_on      = [time_sleep.iam_propagation]
}

# Managed tables of this catalog are stored in OUR bucket, under unity/
resource "databricks_catalog" "ecom" {
  name          = local.catalog
  storage_root  = "s3://${aws_s3_bucket.landing.id}/unity/${local.catalog}"
  comment       = "E-commerce data platform v2 (${var.env})"
  force_destroy = true
  depends_on    = [databricks_external_location.landing]
}

resource "databricks_schema" "layer" {
  for_each      = toset(["bronze", "silver", "gold", "ops"])
  catalog_name  = databricks_catalog.ecom.name
  name          = each.key
  comment       = "${each.key} layer"
  force_destroy = true
}

resource "databricks_volume" "checkpoints" {
  name         = "checkpoints"
  catalog_name = databricks_catalog.ecom.name
  schema_name  = databricks_schema.layer["ops"].name
  volume_type  = "MANAGED"
  comment      = "Auto Loader checkpoints and schema history"
}
