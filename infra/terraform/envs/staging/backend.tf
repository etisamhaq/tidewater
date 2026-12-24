# Remote state in the bootstrap bucket (infra/terraform/bootstrap), locked with
# S3's native lock file. Replace the bucket name with bootstrap's output.
terraform {
  backend "s3" {
    bucket       = "REPLACE_WITH_bootstrap_state_bucket"
    key          = "firehose/staging/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }
}
