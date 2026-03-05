############################
# Bronze Layer Crawlers
############################

locals {
  bronze_entities = [
    "orders", "shipments", "inventory", "warehouses",
    "inventory_movements", "vehicles", "routes", "drivers"
  ]
}

resource "aws_glue_crawler" "bronze" {
  for_each      = toset(local.bronze_entities)
  name          = "bronze-${each.key}-crawler"
  database_name = aws_glue_catalog_database.bronze.name
  role          = var.glue_role_arn

  s3_target {
    path = "s3://${var.datalake_bucket}/bronze/${each.key}/"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_NEW_FOLDERS_ONLY"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
    CrawlerOutput = {
      Partitions = {
        AddOrUpdateBehavior = "InheritFromTable"
      }
    }
  })

  tags = {
    Layer  = "bronze"
    Entity = each.key
  }
}

############################
# Gold Layer Crawler
############################

resource "aws_glue_crawler" "gold" {
  name          = "gold-crawler"
  database_name = aws_glue_catalog_database.gold.name
  role          = var.glue_role_arn

  s3_target {
    path = "s3://${var.datalake_bucket}/gold/"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_NEW_FOLDERS_ONLY"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableGroupingPolicy = "CombineCompatibleSchemas"
    }
  })

  tags = {
    Layer = "gold"
  }
}
