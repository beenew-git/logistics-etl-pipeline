############################
# Redshift Subnet Group
############################

resource "aws_redshift_subnet_group" "main" {
  name       = "logistics-redshift-subnet-group-${var.environment}"
  subnet_ids = aws_subnet.private[*].id

  tags = {
    Name = "logistics-redshift-subnet-group-${var.environment}"
  }
}

############################
# Redshift Cluster
############################

resource "aws_redshift_cluster" "main" {
  cluster_identifier = "logistics-dw-${var.environment}"
  database_name      = "logistics_dw"
  master_username    = "admin"
  master_password    = var.master_password
  node_type          = var.environment == "prod" ? "ra3.xlplus" : "dc2.large"
  number_of_nodes    = var.environment == "prod" ? 2 : 1
  cluster_type       = var.environment == "prod" ? "multi-node" : "single-node"

  iam_roles = [var.redshift_role_arn]

  vpc_security_group_ids    = [aws_security_group.redshift.id]
  cluster_subnet_group_name = aws_redshift_subnet_group.main.name

  encrypted                          = true
  enhanced_vpc_routing               = true
  publicly_accessible                = false
  automated_snapshot_retention_period = var.environment == "prod" ? 7 : 1
  preferred_maintenance_window       = "sun:03:00-sun:04:00"

  skip_final_snapshot       = var.environment != "prod"
  final_snapshot_identifier = var.environment == "prod" ? "logistics-dw-final" : null

  logging {
    enable        = true
    bucket_name   = var.logs_bucket
    s3_key_prefix = "redshift-audit-logs/"
  }

  tags = {
    Name = "logistics-dw-${var.environment}"
  }
}
