# Secrets live in AWS Secrets Manager and reach pods through External Secrets
# (k8s/aws/trino/external-secrets.yaml). Terraform creates the containers only:
# values are put by an operator (aws secretsmanager put-secret-value), so no
# secret is ever in Terraform state or in Git.
resource "aws_secretsmanager_secret" "trino_auth" {
  name        = "${var.name}/trino-auth"
  description = "JSON: OIDC_ISSUER, OIDC_CLIENT_ID, OIDC_CLIENT_SECRET, TRINO_SHARED_SECRET"
  kms_key_id  = aws_kms_key.lake.arn
}

resource "aws_secretsmanager_secret" "pseudonym_key" {
  name        = "${var.name}/pseudonym-key"
  description = "Hex key for the analyst pseudonyms (firehose init). Rotating it changes every pseudonym."
  kms_key_id  = aws_kms_key.lake.arn
}

data "aws_iam_policy_document" "external_secrets" {
  statement {
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [
      aws_secretsmanager_secret.trino_auth.arn,
      aws_secretsmanager_secret.pseudonym_key.arn,
      aws_db_instance.dagster.master_user_secret[0].secret_arn,
    ]
  }
  statement {
    actions   = ["kms:Decrypt"]
    resources = [aws_kms_key.lake.arn]
  }
}

resource "aws_iam_policy" "external_secrets" {
  name_prefix = "${var.name}-external-secrets-"
  policy      = data.aws_iam_policy_document.external_secrets.json
}

module "external_secrets_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.48"

  role_name_prefix = "${var.name}-external-secrets-"
  role_policy_arns = { secrets = aws_iam_policy.external_secrets.arn }
  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["external-secrets:external-secrets"]
    }
  }
}
