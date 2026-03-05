############################
# VPC
############################

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_hostnames = true
  enable_dns_support   = true

  tags = {
    Name = "logistics-etl-vpc-${var.environment}"
  }
}

data "aws_availability_zones" "available" {
  state = "available"
}

############################
# Public Subnets (for NAT Gateway)
############################

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(var.vpc_cidr, 8, count.index + 1)
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true

  tags = {
    Name = "logistics-public-${count.index + 1}-${var.environment}"
    Tier = "public"
  }
}

############################
# Private Subnets (for Redshift)
############################

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(var.vpc_cidr, 8, count.index + 10)
  availability_zone = data.aws_availability_zones.available.names[count.index]

  tags = {
    Name = "logistics-private-${count.index + 1}-${var.environment}"
    Tier = "private"
  }
}

############################
# Internet Gateway
############################

resource "aws_internet_gateway" "main" {
  vpc_id = aws_vpc.main.id

  tags = {
    Name = "logistics-igw-${var.environment}"
  }
}

############################
# NAT Gateway
############################

resource "aws_eip" "nat" {
  domain = "vpc"

  tags = {
    Name = "logistics-nat-eip-${var.environment}"
  }
}

resource "aws_nat_gateway" "main" {
  allocation_id = aws_eip.nat.id
  subnet_id     = aws_subnet.public[0].id

  tags = {
    Name = "logistics-nat-${var.environment}"
  }

  depends_on = [aws_internet_gateway.main]
}

############################
# Route Tables
############################

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.main.id
  }

  tags = {
    Name = "logistics-public-rt-${var.environment}"
  }
}

resource "aws_route_table_association" "public" {
  count          = 2
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_route_table" "private" {
  vpc_id = aws_vpc.main.id

  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.main.id
  }

  tags = {
    Name = "logistics-private-rt-${var.environment}"
  }
}

resource "aws_route_table_association" "private" {
  count          = 2
  subnet_id      = aws_subnet.private[count.index].id
  route_table_id = aws_route_table.private.id
}

############################
# S3 VPC Gateway Endpoint
############################

resource "aws_vpc_endpoint" "s3" {
  vpc_id          = aws_vpc.main.id
  service_name    = "com.amazonaws.${data.aws_region.current.name}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids = [aws_route_table.private.id]

  tags = {
    Name = "logistics-s3-endpoint-${var.environment}"
  }
}

data "aws_region" "current" {}

############################
# Security Group for Redshift
############################

resource "aws_security_group" "redshift" {
  name_prefix = "logistics-redshift-"
  description = "Security group for Redshift cluster"
  vpc_id      = aws_vpc.main.id

  # Tableau access
  dynamic "ingress" {
    for_each = length(var.tableau_cidr_blocks) > 0 ? [1] : []
    content {
      from_port   = 5439
      to_port     = 5439
      protocol    = "tcp"
      cidr_blocks = var.tableau_cidr_blocks
      description = "Tableau access"
    }
  }

  # Internal VPC access
  ingress {
    from_port   = 5439
    to_port     = 5439
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
    description = "Internal VPC access"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "Allow all outbound"
  }

  tags = {
    Name = "logistics-redshift-sg-${var.environment}"
  }

  lifecycle {
    create_before_destroy = true
  }
}
