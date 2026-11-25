variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name" {
  type    = string
  default = "firehose"
}

variable "kafka_instance_type" {
  description = "Live load is ~250 events/s (~120 KiB/s); the smallest MSK size is ample."
  type        = string
  default     = "kafka.t3.small"
}

variable "eks_node_instance_type" {
  description = "Measured local footprint of the whole stack is ~4 GB; two 8 GB nodes leave room."
  type        = string
  default     = "t3.large"
}
