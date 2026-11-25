module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.31"

  cluster_name    = var.name
  cluster_version = "1.31"
  vpc_id          = module.vpc.vpc_id
  subnet_ids      = module.vpc.private_subnets

  cluster_endpoint_public_access           = true
  enable_cluster_creator_admin_permissions = true
  enable_irsa                              = true

  eks_managed_node_groups = {
    default = {
      instance_types = [var.eks_node_instance_type]
      min_size       = 2
      max_size       = 3
      desired_size   = 2
    }
  }
}

# The pipeline's IAM role (IRSA): this bucket, these Glue databases, this key.
data "aws_iam_policy_document" "pipeline" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable",
    ]
    resources = concat(
      ["arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}:catalog"],
      [for db in aws_glue_catalog_database.layers : db.arn],
      [for db in aws_glue_catalog_database.layers :
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}:table/${db.name}/*"],
    )
  }
  statement {
    actions   = ["kms:Decrypt", "kms:GenerateDataKey"]
    resources = [aws_kms_key.lake.arn]
  }
}

data "aws_caller_identity" "current" {}

resource "aws_iam_policy" "pipeline" {
  name_prefix = "${var.name}-pipeline-"
  policy      = data.aws_iam_policy_document.pipeline.json
}

module "pipeline_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.48"

  role_name_prefix = "${var.name}-pipeline-"
  role_policy_arns = { lake = aws_iam_policy.pipeline.arn }
  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["firehose:firehose"]
    }
  }
}
