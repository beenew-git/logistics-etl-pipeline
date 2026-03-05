output "datalake_bucket" {
  description = "S3 data lake bucket name"
  value       = module.s3.datalake_bucket_name
}

output "scripts_bucket" {
  description = "S3 scripts bucket name"
  value       = module.s3.scripts_bucket_name
}

output "glue_workflow_name" {
  description = "Glue workflow name"
  value       = module.glue.workflow_name
}

output "redshift_endpoint" {
  description = "Redshift cluster endpoint"
  value       = module.redshift.cluster_endpoint
}

output "redshift_database" {
  description = "Redshift database name"
  value       = "logistics_dw"
}

output "glue_role_arn" {
  description = "Glue ETL IAM role ARN"
  value       = module.iam.glue_role_arn
}

output "redshift_spectrum_role_arn" {
  description = "Redshift Spectrum IAM role ARN"
  value       = module.iam.redshift_spectrum_role_arn
}
