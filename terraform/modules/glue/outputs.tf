output "workflow_name" {
  description = "Glue workflow name"
  value       = aws_glue_workflow.main.name
}

output "job_names" {
  description = "List of all Glue job names"
  value = [
    aws_glue_job.b2s_orders_shipments.name,
    aws_glue_job.b2s_inventory_warehouse.name,
    aws_glue_job.b2s_fleet_routes.name,
    aws_glue_job.s2g_delivery_performance.name,
    aws_glue_job.s2g_inventory_analytics.name,
    aws_glue_job.s2g_fleet_utilization.name,
    aws_glue_job.s2g_operational_summary.name,
  ]
}

output "bronze_database_name" {
  description = "Bronze Glue catalog database name"
  value       = aws_glue_catalog_database.bronze.name
}

output "silver_database_name" {
  description = "Silver Glue catalog database name"
  value       = aws_glue_catalog_database.silver.name
}

output "gold_database_name" {
  description = "Gold Glue catalog database name"
  value       = aws_glue_catalog_database.gold.name
}
