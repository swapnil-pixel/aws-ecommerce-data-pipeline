variable "env" {
  description = "Environment name: dev or prod. Ends every resource name."
  type        = string
  default     = "dev"
}

variable "region" {
  description = "AWS region for the bucket and IAM role (ap-southeast-2 = Sydney)."
  type        = string
  default     = "ap-southeast-2"
}

variable "bucket_suffix" {
  description = "Makes the bucket name globally unique, e.g. 4821 -> ecom-landing-dev-4821."
  type        = string
}

variable "databricks_profile" {
  description = "Profile name in ~/.databrickscfg."
  type        = string
  default     = "DEFAULT"
}

variable "alert_email" {
  description = "Email for pipeline alerts (AWS sends a confirmation link). Empty = no subscription."
  type        = string
  default     = ""
}

variable "landing_retention_days" {
  description = "Delete landing files older than this many days."
  type        = number
  default     = 180
}

variable "airflow_role_name" {
  description = "Existing IAM role of the Airflow EC2 (e.g. ecom-airflow-ec2-role). Empty = skip."
  type        = string
  default     = ""
}

variable "create_airflow_role" {
  description = "true = Terraform creates the Airflow EC2 role named airflow_role_name (new setup). false = the role already exists."
  type        = bool
  default     = false
}

variable "github_repo" {
  description = "Your GitHub repository as owner/name, e.g. ravi-kumar/aws-ecommerce-data-pipeline. Empty = no GitHub deploy role."
  type        = string
  default     = ""
}

variable "github_oidc_provider_exists" {
  description = "true if this AWS account already trusts GitHub Actions (an OIDC provider for token.actions.githubusercontent.com exists)."
  type        = bool
  default     = false
}
