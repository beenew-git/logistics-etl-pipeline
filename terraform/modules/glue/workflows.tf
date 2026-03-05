############################
# Glue Workflow
############################

resource "aws_glue_workflow" "main" {
  name = "logistics-etl-workflow"

  tags = {
    Pipeline = "logistics-etl"
  }
}

############################
# Trigger: Scheduled (Daily 02:00 UTC)
############################

resource "aws_glue_trigger" "scheduled" {
  name          = "logistics-scheduled-trigger"
  type          = "SCHEDULED"
  schedule      = "cron(0 2 * * ? *)"
  workflow_name = aws_glue_workflow.main.name

  dynamic "actions" {
    for_each = aws_glue_crawler.bronze
    content {
      crawler_name = actions.value.name
    }
  }
}

############################
# Trigger: Event-Driven (S3 file arrival)
############################

resource "aws_glue_trigger" "event" {
  name          = "logistics-event-trigger"
  type          = "EVENT"
  workflow_name = aws_glue_workflow.main.name

  event_batching_condition {
    batch_size   = 10
    batch_window = 900 # 15 minutes
  }

  dynamic "actions" {
    for_each = aws_glue_crawler.bronze
    content {
      crawler_name = actions.value.name
    }
  }
}

############################
# Trigger: After Bronze Crawlers -> B2S Jobs
############################

resource "aws_glue_trigger" "after_crawlers" {
  name          = "after-bronze-crawlers"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.main.name

  predicate {
    logical = "AND"

    dynamic "conditions" {
      for_each = aws_glue_crawler.bronze
      content {
        crawler_name = conditions.value.name
        crawl_state  = "SUCCEEDED"
      }
    }
  }

  actions {
    job_name = aws_glue_job.b2s_orders_shipments.name
  }

  actions {
    job_name = aws_glue_job.b2s_inventory_warehouse.name
  }

  actions {
    job_name = aws_glue_job.b2s_fleet_routes.name
  }
}

############################
# Trigger: After B2S Jobs -> S2G Jobs
############################

resource "aws_glue_trigger" "after_b2s" {
  name          = "after-bronze-to-silver"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.main.name

  predicate {
    logical = "AND"

    conditions {
      job_name = aws_glue_job.b2s_orders_shipments.name
      state    = "SUCCEEDED"
    }

    conditions {
      job_name = aws_glue_job.b2s_inventory_warehouse.name
      state    = "SUCCEEDED"
    }

    conditions {
      job_name = aws_glue_job.b2s_fleet_routes.name
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.s2g_delivery_performance.name
  }

  actions {
    job_name = aws_glue_job.s2g_inventory_analytics.name
  }

  actions {
    job_name = aws_glue_job.s2g_fleet_utilization.name
  }
}

############################
# Trigger: After S2G Jobs -> Gold Crawler
############################

resource "aws_glue_trigger" "after_s2g" {
  name          = "after-silver-to-gold"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.main.name

  predicate {
    logical = "AND"

    conditions {
      job_name = aws_glue_job.s2g_delivery_performance.name
      state    = "SUCCEEDED"
    }

    conditions {
      job_name = aws_glue_job.s2g_inventory_analytics.name
      state    = "SUCCEEDED"
    }

    conditions {
      job_name = aws_glue_job.s2g_fleet_utilization.name
      state    = "SUCCEEDED"
    }
  }

  actions {
    crawler_name = aws_glue_crawler.gold.name
  }
}

############################
# Trigger: After Gold Crawler -> Operational Summary + Notification
############################

resource "aws_glue_trigger" "after_gold_crawler" {
  name          = "after-gold-crawler"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.main.name

  predicate {
    conditions {
      crawler_name = aws_glue_crawler.gold.name
      crawl_state  = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.s2g_operational_summary.name
  }
}

############################
# Trigger: After Operational Summary -> Notification
############################

resource "aws_glue_trigger" "after_operational_summary" {
  name          = "after-operational-summary"
  type          = "CONDITIONAL"
  workflow_name = aws_glue_workflow.main.name

  predicate {
    conditions {
      job_name = aws_glue_job.s2g_operational_summary.name
      state    = "SUCCEEDED"
    }
  }

  actions {
    job_name = aws_glue_job.notify_completion.name
  }
}
