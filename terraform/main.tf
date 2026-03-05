terraform {
  required_version = ">= 1.5.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "logistics-etl"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}

module "s3" {
  source      = "./modules/s3"
  environment = var.environment
  account_id  = data.aws_caller_identity.current.account_id
  aws_region  = var.aws_region
}

module "iam" {
  source              = "./modules/iam"
  environment         = var.environment
  datalake_bucket_arn = module.s3.datalake_bucket_arn
  scripts_bucket_arn  = module.s3.scripts_bucket_arn
  logs_bucket_arn     = module.s3.logs_bucket_arn
  aws_region          = var.aws_region
  account_id          = data.aws_caller_identity.current.account_id
}

module "glue" {
  source                 = "./modules/glue"
  environment            = var.environment
  glue_role_arn          = module.iam.glue_role_arn
  datalake_bucket        = module.s3.datalake_bucket_name
  scripts_bucket         = module.s3.scripts_bucket_name
  logs_bucket            = module.s3.logs_bucket_name
  glue_scripts_s3_prefix = "glue_scripts"
}

module "redshift" {
  source                = "./modules/redshift"
  environment           = var.environment
  redshift_role_arn     = module.iam.redshift_spectrum_role_arn
  master_password       = var.redshift_master_password
  vpc_cidr              = var.vpc_cidr
  tableau_cidr_blocks   = var.tableau_cidr_blocks
  logs_bucket           = module.s3.logs_bucket_name
}

module "eventbridge" {
  source               = "./modules/eventbridge"
  environment          = var.environment
  datalake_bucket      = module.s3.datalake_bucket_name
  glue_workflow_name   = module.glue.workflow_name
  eventbridge_role_arn = module.iam.eventbridge_role_arn
}

module "monitoring" {
  source             = "./modules/monitoring"
  environment        = var.environment
  alert_email        = var.alert_email
  glue_job_names     = module.glue.job_names
  workflow_name      = module.glue.workflow_name
  redshift_cluster_id = module.redshift.cluster_identifier
}
