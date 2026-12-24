resource "aws_security_group" "msk" {
  name_prefix = "${var.name}-msk-"
  vpc_id      = module.vpc.vpc_id
  ingress {
    description     = "Kafka over TLS from EKS nodes"
    from_port       = 9094
    to_port         = 9094
    protocol        = "tcp"
    security_groups = [module.eks.node_security_group_id]
  }
}

resource "aws_msk_configuration" "this" {
  name           = var.name
  kafka_versions = ["3.8.x"]
  # Retention must fit inside the 24 h physical-erasure target (ADR 0005).
  server_properties = <<-PROPS
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    log.retention.hours=23
    log.roll.hours=1
  PROPS
}

resource "aws_msk_cluster" "this" {
  cluster_name           = var.name
  kafka_version          = "3.8.x"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = var.kafka_instance_type
    client_subnets  = module.vpc.private_subnets
    security_groups = [aws_security_group.msk.id]
    storage_info {
      ebs_storage_info { volume_size = 100 }
    }
  }

  configuration_info {
    arn      = aws_msk_configuration.this.arn
    revision = aws_msk_configuration.this.latest_revision
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.lake.arn
    encryption_in_transit {
      # Clients must use TLS (KAFKA_SECURITY_PROTOCOL=SSL in k8s/aws, and the
      # Trino audit listener's kafka-client.properties).
      client_broker = "TLS"
      in_cluster    = true
    }
  }
}
