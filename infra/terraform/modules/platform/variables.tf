variable "environment" {
  description = "dev, staging or prod."
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging or prod."
  }
}

variable "region" {
  type = string
}

variable "name" {
  description = "Prefix for every resource; one per environment, e.g. firehose-dev."
  type        = string
}

variable "vpc_cidr" {
  description = "A /16 per environment, distinct so environments can be peered later."
  type        = string
}

variable "eks_version" {
  description = "Kubernetes minor version. Upgrade one minor at a time, dev first."
  type        = string
  default     = "1.36"
}

variable "eks_public_endpoint" {
  description = "Expose the EKS API publicly. Prod keeps it private (reach it over a VPN or bastion)."
  type        = bool
  default     = false
}

variable "eks_public_endpoint_cidrs" {
  description = "CIDRs allowed to reach a public EKS API."
  type        = list(string)
  default     = []
}

variable "eks_node_instance_type" {
  description = "Measured local footprint of the whole stack is ~4 GB; two 8 GB nodes leave room."
  type        = string
  default     = "t3.large"
}

variable "eks_node_count" {
  description = "min, desired and max nodes in the default node group."
  type        = object({ min = number, desired = number, max = number })
  default     = { min = 2, desired = 2, max = 3 }
}

variable "kafka_instance_type" {
  description = "Live load is ~250 events/s (~120 KiB/s); the smallest MSK size is ample."
  type        = string
  default     = "kafka.t3.small"
}

variable "single_nat_gateway" {
  description = "One NAT gateway instead of one per AZ (~$65/month cheaper, no AZ-level egress HA)."
  type        = bool
  default     = true
}

variable "dagster_db_instance_class" {
  description = "Dagster's storage is small (runs, events, schedules); the smallest class is ample."
  type        = string
  default     = "db.t4g.micro"
}

variable "dagster_db_multi_az" {
  description = "A standby in a second AZ for Dagster's database. On in prod."
  type        = bool
  default     = false
}
