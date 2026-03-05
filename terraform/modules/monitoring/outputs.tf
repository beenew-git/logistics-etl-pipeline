output "sns_topic_arn" {
  description = "SNS topic ARN for ETL alerts"
  value       = aws_sns_topic.etl_alerts.arn
}

output "dashboard_name" {
  description = "CloudWatch dashboard name"
  value       = aws_cloudwatch_dashboard.etl_operations.dashboard_name
}
