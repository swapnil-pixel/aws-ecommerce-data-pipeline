# Lets GitHub Actions upload the Airflow DAGs to S3 without any stored password or key.
#
# GitHub proves who it is with a short-lived token (OpenID Connect, "OIDC"); AWS trusts
# tokens from your repository only, and gives them this role for a few minutes.
# github_repo = ""                     : skip this file
# github_oidc_provider_exists = true   : the account already trusts GitHub (made earlier);
#                                         reuse it instead of creating a second one

locals {
  github_enabled = var.github_repo != ""
  # "owner/repo" split in two. Newer repositories send the subject with numeric ids,
  # e.g. repo:owner@123/repo@456:ref:refs/heads/advanced, so both forms are trusted.
  github_owner     = local.github_enabled ? split("/", var.github_repo)[0] : ""
  github_repo_name = local.github_enabled ? split("/", var.github_repo)[1] : ""
  github_oidc_arn = local.github_enabled ? (
    var.github_oidc_provider_exists ? data.aws_iam_openid_connect_provider.github[0].arn : aws_iam_openid_connect_provider.github[0].arn
  ) : ""
}

resource "aws_iam_openid_connect_provider" "github" {
  count           = local.github_enabled && !var.github_oidc_provider_exists ? 1 : 0
  url             = "https://token.actions.githubusercontent.com"
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = ["6938fd4d98bab03faadb97b34396831e3780aea1", "1c58a3a8518e8759bf075b76b750d4f2df264fcd"]
}

data "aws_iam_openid_connect_provider" "github" {
  count = local.github_enabled && var.github_oidc_provider_exists ? 1 : 0
  url   = "https://token.actions.githubusercontent.com"
}

resource "aws_iam_role" "github_deploy" {
  count = local.github_enabled ? 1 : 0
  name  = "ecom-github-deploy-${var.env}"
  # only GitHub Actions runs of YOUR repository may use this role
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = local.github_oidc_arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = {
        StringEquals = { "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com" }
        StringLike = { "token.actions.githubusercontent.com:sub" = [
          "repo:${var.github_repo}:*",
          "repo:${local.github_owner}@*/${local.github_repo_name}@*:*"
        ] }
      }
    }]
  })
}

# It may only write under scripts/ in the landing bucket (where the DAGs go)
resource "aws_iam_role_policy" "github_deploy" {
  count = local.github_enabled ? 1 : 0
  name  = "ecom-deploy-airflow-code"
  role  = aws_iam_role.github_deploy[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Sid = "ListScripts", Effect = "Allow", Action = ["s3:ListBucket"], Resource = aws_s3_bucket.landing.arn,
      Condition = { StringLike = { "s3:prefix" = ["scripts/*", "scripts"] } } },
      { Sid = "WriteScripts", Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      Resource = "${aws_s3_bucket.landing.arn}/scripts/*" }
    ]
  })
}
