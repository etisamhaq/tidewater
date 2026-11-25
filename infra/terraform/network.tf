module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 5.16"

  name            = var.name
  cidr            = "10.40.0.0/16"
  azs             = slice(data.aws_availability_zones.available.names, 0, 3)
  private_subnets = ["10.40.0.0/20", "10.40.16.0/20", "10.40.32.0/20"]
  public_subnets  = ["10.40.128.0/24", "10.40.129.0/24", "10.40.130.0/24"]

  # One NAT gateway, not one per AZ: the only egress is the Jetstream socket
  # and image pulls. Saves ~$65/month at the cost of AZ-level egress HA.
  enable_nat_gateway = true
  single_nat_gateway = true
}

data "aws_availability_zones" "available" { state = "available" }

# S3 traffic stays inside the VPC: no NAT data-processing charges for the lake.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = module.vpc.vpc_id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = module.vpc.private_route_table_ids
}
