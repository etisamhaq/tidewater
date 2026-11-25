output "lake_bucket" { value = aws_s3_bucket.lake.bucket }
output "msk_bootstrap" { value = aws_msk_cluster.this.bootstrap_brokers }
output "pipeline_role_arn" { value = module.pipeline_irsa.iam_role_arn }
output "cluster_name" { value = module.eks.cluster_name }
