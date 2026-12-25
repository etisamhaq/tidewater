# prod: private EKS API, one NAT gateway per AZ, three nodes across three AZs, MSK on m7g brokers (t3 brokers have burst credits that run out under sustained load).
terraform {
  required_version = ">= 1.10"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}

provider "aws" {
  region = "us-east-1"
  default_tags {
    tags = { project = "firehose-lakehouse", environment = "prod", managed-by = "terraform" }
  }
}

module "platform" {
  source = "../../modules/platform"

  environment         = "prod"
  region              = "us-east-1"
  name                = "firehose-prod"
  vpc_cidr            = "10.42.0.0/16"
  eks_public_endpoint = false
  eks_node_count      = { min = 3, desired = 3, max = 6 }
  kafka_instance_type = "kafka.m7g.large"
  single_nat_gateway  = false
  dagster_db_multi_az = true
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
