variable "environment" {
  description = "Environment name"
  type        = string
}

variable "datalake_bucket" {
  description = "Data lake S3 bucket name"
  type        = string
}

variable "glue_workflow_name" {
  description = "Glue workflow name to trigger"
  type        = string
}

variable "eventbridge_role_arn" {
  description = "IAM role ARN for EventBridge"
  type        = string
}
