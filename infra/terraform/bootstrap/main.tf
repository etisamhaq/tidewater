# One-time, per AWS account: the bucket that holds every environment's
# Terraform state. Applied once with local state, by hand:
#   terraform -chdir=infra/terraform/bootstrap init && ... apply
# Locking uses S3's native lock file (use_lockfile, Terraform >= 1.10), so no
# DynamoDB table is needed.
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "firehose-lakehouse", managed-by = "terraform" } }
}

resource "aws_s3_bucket" "state" {
  bucket_prefix = "firehose-tfstate-"
  lifecycle { prevent_destroy = true }
}

# State history: versioning lets a corrupted or wrongly applied state be rolled
# back. (The lake bucket deliberately has versioning off; see lake.tf.)
resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    id     = "expire-old-state-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = 90 }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "aws:kms" }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

output "state_bucket" {
  description = "Put this in each envs/<env>/backend.tf."
  value       = aws_s3_bucket.state.bucket
}
