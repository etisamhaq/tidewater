terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
  # Configure a remote backend (S3 + DynamoDB lock) before real use:
  # backend "s3" { bucket = "...", key = "firehose/terraform.tfstate", region = "us-east-1" }
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "firehose-lakehouse", managed-by = "terraform" } }
}
