module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 20.31"

  cluster_name    = var.name
  cluster_version = var.eks_version
  vpc_id          = module.vpc.vpc_id
  subnet_ids      = module.vpc.private_subnets

  cluster_endpoint_public_access           = var.eks_public_endpoint
  cluster_endpoint_public_access_cidrs     = var.eks_public_endpoint_cidrs
  enable_cluster_creator_admin_permissions = true
  enable_irsa                              = true

  eks_managed_node_groups = {
    default = {
      # Amazon Linux 2 AMIs are not published for Kubernetes 1.33 and later.
      ami_type       = "AL2023_x86_64_STANDARD"
      instance_types = [var.eks_node_instance_type]
      min_size       = var.eks_node_count.min
      max_size       = var.eks_node_count.max
      desired_size   = var.eks_node_count.desired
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
    actions   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketVersions"]
    resources = [aws_s3_bucket.lake.arn]
  }
  # Restoring a table copies a noncurrent version back (firehose dr restore).
  statement {
    actions   = ["s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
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

# Dagster's maintenance deletes noncurrent versions older than the restore
# window (firehose.dr.purge_noncurrent). That is the only S3 access Dagster
# has; everything else it does goes through Trino.
data "aws_iam_policy_document" "lake_versions" {
  statement {
    actions   = ["s3:ListBucketVersions"]
    resources = [aws_s3_bucket.lake.arn]
  }
  statement {
    actions   = ["s3:DeleteObjectVersion"]
    resources = ["${aws_s3_bucket.lake.arn}/*"]
  }
}

resource "aws_iam_policy" "lake_versions" {
  name_prefix = "${var.name}-lake-versions-"
  policy      = data.aws_iam_policy_document.lake_versions.json
}

resource "aws_iam_policy" "pipeline" {
  name_prefix = "${var.name}-pipeline-"
  policy      = data.aws_iam_policy_document.pipeline.json
}

# One role per workload that touches S3 and Glue, so CloudTrail says which one
# did what. The writer, audit and init jobs (service account `firehose`) write
# Iceberg directly; Trino executes every SQL write; Dagster may only purge
# expired noncurrent versions. Ingest and lake-metrics reach the lake only
# through Trino and get no AWS role at all.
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

module "trino_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.48"

  role_name_prefix = "${var.name}-trino-"
  role_policy_arns = { lake = aws_iam_policy.pipeline.arn }
  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["firehose:trino"]
    }
  }
}

module "dagster_irsa" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role-for-service-accounts-eks"
  version = "~> 5.48"

  role_name_prefix = "${var.name}-dagster-"
  role_policy_arns = { versions = aws_iam_policy.lake_versions.arn }
  oidc_providers = {
    main = {
      provider_arn               = module.eks.oidc_provider_arn
      namespace_service_accounts = ["firehose:dagster"]
    }
  }
}
