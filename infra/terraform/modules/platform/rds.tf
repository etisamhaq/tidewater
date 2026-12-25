# Dagster's run, event and schedule storage (docs/adr/0011-disaster-recovery.md).
# Point-in-time recovery from automated backups (RPO about 5 minutes), Multi-AZ
# in prod. RDS generates the master password and keeps it in Secrets Manager
# (manage_master_user_password), so it is never in Terraform state; External
# Secrets hands it to the Dagster pods.
resource "aws_db_subnet_group" "dagster" {
  name_prefix = "${var.name}-dagster-"
  subnet_ids  = module.vpc.private_subnets
}

resource "aws_security_group" "dagster_db" {
  name_prefix = "${var.name}-dagster-db-"
  description = "Postgres for Dagster, reachable from the EKS nodes only"
  vpc_id      = module.vpc.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "dagster_db_from_nodes" {
  security_group_id            = aws_security_group.dagster_db.id
  referenced_security_group_id = module.eks.node_security_group_id
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
}

resource "aws_db_instance" "dagster" {
  identifier_prefix = "${var.name}-dagster-"
  engine            = "postgres"
  engine_version    = "16"
  instance_class    = var.dagster_db_instance_class
  allocated_storage = 20
  storage_encrypted = true
  kms_key_id        = aws_kms_key.lake.arn

  db_name                       = "dagster"
  username                      = "dagster"
  manage_master_user_password   = true
  master_user_secret_kms_key_id = aws_kms_key.lake.key_id

  multi_az               = var.dagster_db_multi_az
  db_subnet_group_name   = aws_db_subnet_group.dagster.name
  vpc_security_group_ids = [aws_security_group.dagster_db.id]
  publicly_accessible    = false

  backup_retention_period    = 7
  copy_tags_to_snapshot      = true
  auto_minor_version_upgrade = true
  deletion_protection        = var.environment == "prod"
  skip_final_snapshot        = var.environment != "prod"
  final_snapshot_identifier  = "${var.name}-dagster-final"
}
