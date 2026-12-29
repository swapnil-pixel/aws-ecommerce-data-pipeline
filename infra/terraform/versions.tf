terraform {
  required_version = ">= 1.6"
  required_providers {
    aws        = { source = "hashicorp/aws", version = "~> 5.0" }
    databricks = { source = "databricks/databricks", version = "~> 1.60" }
    time       = { source = "hashicorp/time", version = "~> 0.12" }
  }
  # State is kept locally for now (terraform.tfstate in this folder, never committed).
  # Later: move it to s3://ecom-platform-<suffix>/tfstate/<env>/ with a backend "s3" block.
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "ecom-v2", Environment = var.env, ManagedBy = "terraform" }
  }
}

# Uses the profile written by `databricks auth login` / `databricks configure` (~/.databrickscfg)
provider "databricks" {
  profile = var.databricks_profile
}
