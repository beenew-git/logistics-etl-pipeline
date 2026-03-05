locals {
  common_job_args = {
    "--job-bookmark-option"              = "job-bookmark-enable"
    "--enable-continuous-cloudwatch-log"  = "true"
    "--enable-spark-ui"                  = "true"
    "--spark-event-logs-path"            = "s3://${var.logs_bucket}/spark-ui-logs/"
    "--extra-py-files"                   = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/common/utils.py,s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/common/data_quality.py,s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/common/config.py"
    "--datalake_bucket"                  = var.datalake_bucket
  }
}

############################
# Bronze-to-Silver Jobs
############################

resource "aws_glue_job" "b2s_orders_shipments" {
  name     = "bronze-to-silver-orders-shipments"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/bronze_to_silver/orders_shipments.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 120
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--source_database"        = aws_glue_catalog_database.bronze.name
    "--source_table_orders"    = "orders"
    "--source_table_shipments" = "shipments"
    "--target_path_orders"     = "s3://${var.datalake_bucket}/silver/orders/"
    "--target_path_shipments"  = "s3://${var.datalake_bucket}/silver/shipments/"
    "--rejected_path"          = "s3://${var.datalake_bucket}/rejected/"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer     = "bronze-to-silver"
    Domain    = "orders-shipments"
  }
}

resource "aws_glue_job" "b2s_inventory_warehouse" {
  name     = "bronze-to-silver-inventory-warehouse"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/bronze_to_silver/inventory_warehouse.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 120
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--source_database"                = aws_glue_catalog_database.bronze.name
    "--source_table_inventory"         = "inventory"
    "--source_table_warehouses"        = "warehouses"
    "--source_table_inventory_movements" = "inventory_movements"
    "--target_path_inventory"          = "s3://${var.datalake_bucket}/silver/inventory/"
    "--target_path_warehouses"         = "s3://${var.datalake_bucket}/silver/warehouses/"
    "--target_path_inventory_movements" = "s3://${var.datalake_bucket}/silver/inventory_movements/"
    "--rejected_path"                  = "s3://${var.datalake_bucket}/rejected/"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer     = "bronze-to-silver"
    Domain    = "inventory-warehouse"
  }
}

resource "aws_glue_job" "b2s_fleet_routes" {
  name     = "bronze-to-silver-fleet-routes"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/bronze_to_silver/fleet_routes.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 120
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--source_database"        = aws_glue_catalog_database.bronze.name
    "--source_table_vehicles"  = "vehicles"
    "--source_table_routes"    = "routes"
    "--source_table_drivers"   = "drivers"
    "--target_path_vehicles"   = "s3://${var.datalake_bucket}/silver/vehicles/"
    "--target_path_routes"     = "s3://${var.datalake_bucket}/silver/routes/"
    "--target_path_drivers"    = "s3://${var.datalake_bucket}/silver/drivers/"
    "--rejected_path"          = "s3://${var.datalake_bucket}/rejected/"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer     = "bronze-to-silver"
    Domain    = "fleet-routes"
  }
}

############################
# Silver-to-Gold Jobs
############################

resource "aws_glue_job" "s2g_delivery_performance" {
  name     = "silver-to-gold-delivery-performance"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/silver_to_gold/delivery_performance.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 10
  timeout           = 120
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--silver_path" = "s3://${var.datalake_bucket}/silver"
    "--gold_path"   = "s3://${var.datalake_bucket}/gold"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer  = "silver-to-gold"
    Domain = "delivery-performance"
  }
}

resource "aws_glue_job" "s2g_inventory_analytics" {
  name     = "silver-to-gold-inventory-analytics"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/silver_to_gold/inventory_analytics.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 10
  timeout           = 120
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--silver_path" = "s3://${var.datalake_bucket}/silver"
    "--gold_path"   = "s3://${var.datalake_bucket}/gold"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer  = "silver-to-gold"
    Domain = "inventory-analytics"
  }
}

resource "aws_glue_job" "s2g_fleet_utilization" {
  name     = "silver-to-gold-fleet-utilization"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/silver_to_gold/fleet_utilization.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 10
  timeout           = 120
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--silver_path" = "s3://${var.datalake_bucket}/silver"
    "--gold_path"   = "s3://${var.datalake_bucket}/gold"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer  = "silver-to-gold"
    Domain = "fleet-utilization"
  }
}

resource "aws_glue_job" "s2g_operational_summary" {
  name     = "silver-to-gold-operational-summary"
  role_arn = var.glue_role_arn

  command {
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/silver_to_gold/operational_summary.py"
    python_version  = "3"
  }

  glue_version      = "4.0"
  worker_type       = "G.1X"
  number_of_workers = 5
  timeout           = 60
  max_retries       = 1

  default_arguments = merge(local.common_job_args, {
    "--gold_path" = "s3://${var.datalake_bucket}/gold"
  })

  execution_property {
    max_concurrent_runs = 1
  }

  tags = {
    Layer  = "silver-to-gold"
    Domain = "operational-summary"
  }
}

############################
# Notification Job (Python Shell)
############################

resource "aws_glue_job" "notify_completion" {
  name     = "logistics-etl-notify-completion"
  role_arn = var.glue_role_arn

  command {
    name            = "pythonshell"
    script_location = "s3://${var.scripts_bucket}/${var.glue_scripts_s3_prefix}/common/notify.py"
    python_version  = "3.9"
  }

  max_capacity = 0.0625
  timeout      = 10
  max_retries  = 0

  default_arguments = {
    "--sns_topic_arn" = "SET_AFTER_MONITORING_MODULE_DEPLOY"
  }

  tags = {
    Layer = "notification"
  }
}
