# Uncomment and configure after creating the state bucket manually:
#
# terraform {
#   backend "s3" {
#     bucket         = "logistics-terraform-state-ACCOUNT_ID"
#     key            = "etl-pipeline/terraform.tfstate"
#     region         = "us-east-1"
#     dynamodb_table = "terraform-locks"
#     encrypt        = true
#   }
# }
