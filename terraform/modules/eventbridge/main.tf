############################
# EventBridge Rule: S3 CSV Upload
############################

resource "aws_cloudwatch_event_rule" "s3_csv_upload" {
  name        = "logistics-s3-csv-upload-${var.environment}"
  description = "Trigger ETL workflow when new CSV files land in bronze prefix"

  event_pattern = jsonencode({
    source      = ["aws.s3"]
    detail-type = ["Object Created"]
    detail = {
      bucket = {
        name = [var.datalake_bucket]
      }
      object = {
        key = [{ prefix = "bronze/" }]
      }
    }
  })

  tags = {
    Pipeline = "logistics-etl"
  }
}

############################
# EventBridge Target: Glue Workflow
############################

resource "aws_cloudwatch_event_target" "glue_workflow" {
  rule      = aws_cloudwatch_event_rule.s3_csv_upload.name
  target_id = "logistics-glue-workflow"
  arn       = "arn:aws:glue:${data.aws_region.current.name}:${data.aws_caller_identity.current.account_id}:workflow/${var.glue_workflow_name}"
  role_arn  = var.eventbridge_role_arn
}

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}
