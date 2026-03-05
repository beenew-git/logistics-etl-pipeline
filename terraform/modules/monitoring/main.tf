############################
# SNS Topic for Alerts
############################

resource "aws_sns_topic" "etl_alerts" {
  name = "logistics-etl-alerts-${var.environment}"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.etl_alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

############################
# CloudWatch Alarms: Glue Job Failures
############################

resource "aws_cloudwatch_metric_alarm" "glue_job_failure" {
  for_each            = toset(var.glue_job_names)
  alarm_name          = "glue-job-failure-${each.key}-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "glue.driver.aggregate.numFailedTasks"
  namespace           = "Glue"
  period              = 300
  statistic           = "Sum"
  threshold           = 0
  alarm_description   = "Glue job ${each.key} has failed tasks"
  alarm_actions       = [aws_sns_topic.etl_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    JobName  = each.key
    JobRunId = "ALL"
    Type     = "gauge"
  }

  tags = {
    Job = each.key
  }
}

############################
# CloudWatch Alarm: High Rejection Rate
############################

resource "aws_cloudwatch_metric_alarm" "high_rejection_rate" {
  alarm_name          = "etl-high-rejection-rate-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = 5
  alarm_description   = "Data quality rejection rate exceeds 5%"
  alarm_actions       = [aws_sns_topic.etl_alerts.arn]
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "rejection_rate"
    expression  = "(rejected / total) * 100"
    label       = "Rejection Rate %"
    return_data = true
  }

  metric_query {
    id = "rejected"
    metric {
      metric_name = "RecordsRejected"
      namespace   = "LogisticsETL"
      period      = 3600
      stat        = "Sum"
    }
  }

  metric_query {
    id = "total"
    metric {
      metric_name = "RecordsProcessed"
      namespace   = "LogisticsETL"
      period      = 3600
      stat        = "Sum"
    }
  }
}

############################
# CloudWatch Alarm: Redshift CPU
############################

resource "aws_cloudwatch_metric_alarm" "redshift_cpu" {
  alarm_name          = "redshift-high-cpu-${var.environment}"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "CPUUtilization"
  namespace           = "AWS/Redshift"
  period              = 300
  statistic           = "Average"
  threshold           = 80
  alarm_description   = "Redshift CPU utilization above 80% for 15 minutes"
  alarm_actions       = [aws_sns_topic.etl_alerts.arn]
  treat_missing_data  = "notBreaching"

  dimensions = {
    ClusterIdentifier = var.redshift_cluster_id
  }
}

############################
# CloudWatch Dashboard
############################

resource "aws_cloudwatch_dashboard" "etl_operations" {
  dashboard_name = "logistics-etl-operations-${var.environment}"
  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "text"
        x      = 0
        y      = 0
        width  = 24
        height = 1
        properties = {
          markdown = "# Logistics ETL Pipeline - Operations Dashboard"
        }
      },
      {
        type   = "metric"
        x      = 0
        y      = 1
        width  = 12
        height = 6
        properties = {
          title   = "Records Processed by Job"
          metrics = [for job in var.glue_job_names :
            ["LogisticsETL", "RecordsProcessed", "JobName", job]
          ]
          period = 86400
          stat   = "Sum"
          region = data.aws_region.current.name
          view   = "bar"
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 1
        width  = 12
        height = 6
        properties = {
          title   = "Records Rejected by Job"
          metrics = [for job in var.glue_job_names :
            ["LogisticsETL", "RecordsRejected", "JobName", job]
          ]
          period = 86400
          stat   = "Sum"
          region = data.aws_region.current.name
          view   = "bar"
        }
      },
      {
        type   = "metric"
        x      = 0
        y      = 7
        width  = 12
        height = 6
        properties = {
          title  = "Redshift CPU Utilization"
          metrics = [
            ["AWS/Redshift", "CPUUtilization", "ClusterIdentifier", var.redshift_cluster_id]
          ]
          period = 300
          stat   = "Average"
          region = data.aws_region.current.name
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 7
        width  = 12
        height = 6
        properties = {
          title  = "Redshift Disk Space Used"
          metrics = [
            ["AWS/Redshift", "PercentageDiskSpaceUsed", "ClusterIdentifier", var.redshift_cluster_id]
          ]
          period = 300
          stat   = "Average"
          region = data.aws_region.current.name
        }
      }
    ]
  })
}

data "aws_region" "current" {}
