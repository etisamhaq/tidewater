# The whole platform for one environment (dev, staging or prod): network, EKS,
# MSK, the lake bucket and Glue databases, and the pipeline's IAM role. The
# provider is configured by the calling environment (envs/<env>/main.tf).
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}
