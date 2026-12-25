# staging: production's shape at dev's size; promotion target before prod.
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}

provider "aws" {
  region = "us-east-1"
  default_tags {
    tags = { project = "firehose-lakehouse", environment = "staging", managed-by = "terraform" }
  }
}

module "platform" {
  source = "../../modules/platform"

  environment         = "staging"
  region              = "us-east-1"
  name                = "firehose-staging"
  vpc_cidr            = "10.41.0.0/16"
  eks_public_endpoint = false
  eks_node_count      = { min = 2, desired = 2, max = 4 }
  kafka_instance_type = "kafka.t3.small"
  single_nat_gateway  = true
}

output "lake_bucket" { value = module.platform.lake_bucket }
output "msk_bootstrap" { value = module.platform.msk_bootstrap }
output "pipeline_role_arn" { value = module.platform.pipeline_role_arn }
output "cluster_name" { value = module.platform.cluster_name }
output "trino_role_arn" { value = module.platform.trino_role_arn }
output "external_secrets_role_arn" { value = module.platform.external_secrets_role_arn }
output "oidc_issuer" { value = module.platform.oidc_issuer }
output "trino_auth_secret" { value = module.platform.trino_auth_secret }
output "pseudonym_key_secret" { value = module.platform.pseudonym_key_secret }
output "dagster_role_arn" { value = module.platform.dagster_role_arn }
output "dagster_db_host" { value = module.platform.dagster_db_host }
output "dagster_db_secret_arn" { value = module.platform.dagster_db_secret_arn }
