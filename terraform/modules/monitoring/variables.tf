variable "environment" {
  description = "Environment name"
  type        = string
}

variable "alert_email" {
  description = "Email for ETL alerts"
  type        = string
}

variable "glue_job_names" {
  description = "List of Glue job names to monitor"
  type        = list(string)
}

variable "workflow_name" {
  description = "Glue workflow name"
  type        = string
}

variable "redshift_cluster_id" {
  description = "Redshift cluster identifier"
  type        = string
}
