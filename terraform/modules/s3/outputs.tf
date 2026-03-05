output "datalake_bucket_name" {
  description = "Data lake S3 bucket name"
  value       = aws_s3_bucket.datalake.id
}

output "datalake_bucket_arn" {
  description = "Data lake S3 bucket ARN"
  value       = aws_s3_bucket.datalake.arn
}

output "scripts_bucket_name" {
  description = "Scripts S3 bucket name"
  value       = aws_s3_bucket.scripts.id
}

output "scripts_bucket_arn" {
  description = "Scripts S3 bucket ARN"
  value       = aws_s3_bucket.scripts.arn
}

output "logs_bucket_name" {
  description = "Logs S3 bucket name"
  value       = aws_s3_bucket.logs.id
}

output "logs_bucket_arn" {
  description = "Logs S3 bucket ARN"
  value       = aws_s3_bucket.logs.arn
}
