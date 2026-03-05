variable "environment" {
  description = "Environment name"
  type        = string
}

variable "redshift_role_arn" {
  description = "IAM role ARN for Redshift Spectrum"
  type        = string
}

variable "master_password" {
  description = "Redshift master password"
  type        = string
  sensitive   = true
}

variable "vpc_cidr" {
  description = "VPC CIDR block"
  type        = string
}

variable "tableau_cidr_blocks" {
  description = "CIDR blocks for Tableau access"
  type        = list(string)
  default     = []
}

variable "logs_bucket" {
  description = "S3 bucket name for Redshift audit logs"
  type        = string
}
