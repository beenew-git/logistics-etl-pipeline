variable "environment" {
  description = "Environment name"
  type        = string
}

variable "datalake_bucket_arn" {
  description = "ARN of the data lake S3 bucket"
  type        = string
}

variable "scripts_bucket_arn" {
  description = "ARN of the scripts S3 bucket"
  type        = string
}

variable "logs_bucket_arn" {
  description = "ARN of the logs S3 bucket"
  type        = string
}

variable "aws_region" {
  description = "AWS region"
  type        = string
}

variable "account_id" {
  description = "AWS account ID"
  type        = string
}
