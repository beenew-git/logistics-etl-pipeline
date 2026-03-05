variable "environment" {
  description = "Environment name"
  type        = string
}

variable "glue_role_arn" {
  description = "IAM role ARN for Glue jobs and crawlers"
  type        = string
}

variable "datalake_bucket" {
  description = "Data lake S3 bucket name"
  type        = string
}

variable "scripts_bucket" {
  description = "Scripts S3 bucket name"
  type        = string
}

variable "logs_bucket" {
  description = "Logs S3 bucket name"
  type        = string
}

variable "glue_scripts_s3_prefix" {
  description = "S3 prefix for Glue scripts"
  type        = string
  default     = "glue_scripts"
}
