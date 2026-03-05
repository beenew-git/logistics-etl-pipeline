output "glue_role_arn" {
  description = "Glue ETL IAM role ARN"
  value       = aws_iam_role.glue_etl.arn
}

output "redshift_spectrum_role_arn" {
  description = "Redshift Spectrum IAM role ARN"
  value       = aws_iam_role.redshift_spectrum.arn
}

output "eventbridge_role_arn" {
  description = "EventBridge IAM role ARN"
  value       = aws_iam_role.eventbridge.arn
}
