"""
Silver-to-Gold ETL: Operational Summary
Cross-domain daily KPIs aggregated from all Gold tables.
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, count, sum as _sum, avg, when, lit,
    year, month, lpad, current_timestamp, countDistinct
)
from pyspark.sql.types import DecimalType, IntegerType

from utils import (
    init_glue_job, write_parquet_partitioned,
    publish_cloudwatch_metrics
)

logger = logging.getLogger("logistics-etl")

args, spark, glueContext, job = init_glue_job([
    "gold_path", "datalake_bucket"
])

try:
    gold_path = args["gold_path"]

    # ============================================================
    # Read Gold Tables
    # ============================================================

    delivery_df = spark.read.parquet(f"{gold_path}/delivery_performance/")
    inventory_df = spark.read.parquet(f"{gold_path}/inventory_analytics/")
    fleet_df = spark.read.parquet(f"{gold_path}/fleet_utilization/")

    # ============================================================
    # Delivery KPIs (aggregated across warehouses per day)
    # ============================================================

    delivery_summary = delivery_df.groupBy("report_date").agg(
        _sum("total_orders").alias("total_orders"),
        _sum("total_order_value").cast(DecimalType(14, 2))
            .alias("total_order_value"),
        _sum("total_shipments").alias("total_shipments_created"),
        _sum("shipments_delivered").alias("total_shipments_delivered"),
        avg("on_time_delivery_rate").cast(DecimalType(5, 2))
            .alias("overall_on_time_rate"),
        avg("avg_delivery_days").cast(DecimalType(6, 2))
            .alias("avg_delivery_time_days"),
        _sum("total_shipping_cost").cast(DecimalType(14, 2))
            .alias("total_shipping_cost"),
    )

    # Cost per delivery
    delivery_summary = delivery_summary.withColumn(
        "cost_per_delivery",
        when(
            col("total_shipments_delivered") > 0,
            (col("total_shipping_cost") / col("total_shipments_delivered"))
                .cast(DecimalType(10, 2))
        ).otherwise(lit(None))
    )

    # ============================================================
    # Fleet KPIs (aggregated per day)
    # ============================================================

    fleet_summary = fleet_df.groupBy("report_date").agg(
        _sum(when(col("vehicle_status") == "ACTIVE", 1).otherwise(0))
            .cast(IntegerType()).alias("active_vehicles"),
        _sum(when(col("vehicle_status") == "MAINTENANCE", 1).otherwise(0))
            .cast(IntegerType()).alias("vehicles_in_maintenance"),
        _sum("total_distance_km").cast(DecimalType(12, 2))
            .alias("total_distance_covered_km"),
        _sum("total_fuel_consumed").cast(DecimalType(10, 2))
            .alias("total_fuel_consumed"),
        avg("fuel_efficiency_km_per_l").cast(DecimalType(6, 2))
            .alias("avg_fuel_efficiency"),
    )

    # ============================================================
    # Inventory KPIs (snapshot for each day)
    # ============================================================

    inventory_summary = inventory_df \
        .withColumnRenamed("snapshot_date", "report_date") \
        .groupBy("report_date").agg(
            countDistinct(
                when(col("stockout_flag") == True, col("warehouse_id"))
            ).cast(IntegerType()).alias("warehouses_with_stockouts"),
            _sum(when(col("stockout_flag") == True, 1).otherwise(0))
                .cast(IntegerType()).alias("total_stockout_products"),
            _sum("inventory_value").cast(DecimalType(16, 2))
                .alias("total_inventory_value"),
        )

    # ============================================================
    # Join All Summaries
    # ============================================================

    operational_summary = delivery_summary \
        .join(fleet_summary, "report_date", "full_outer") \
        .join(inventory_summary, "report_date", "full_outer")

    # Fill nulls with 0 for missing domains on a given day
    numeric_cols = [
        "total_orders", "total_order_value", "total_shipments_created",
        "total_shipments_delivered", "total_shipping_cost",
        "active_vehicles", "vehicles_in_maintenance",
        "total_distance_covered_km", "total_fuel_consumed",
        "warehouses_with_stockouts", "total_stockout_products",
        "total_inventory_value"
    ]
    operational_summary = operational_summary.fillna(0, numeric_cols)

    # Add metadata and partition columns
    operational_summary = operational_summary \
        .withColumn("_processed_timestamp", current_timestamp()) \
        .withColumn("year", year(col("report_date")).cast("string")) \
        .withColumn("month", lpad(month(col("report_date")).cast("string"), 2, "0"))

    # ============================================================
    # Write Gold Output
    # ============================================================

    write_parquet_partitioned(
        operational_summary,
        f"{gold_path}/operational_summary/",
        ["year", "month"]
    )

    output_count = operational_summary.count()

    publish_cloudwatch_metrics(args["JOB_NAME"], {
        "RecordsProcessed": output_count,
        "RecordsOutput": output_count,
    })

    logger.info(json.dumps({
        "event": "JOB_COMPLETE",
        "job_name": args["JOB_NAME"],
        "output_records": output_count
    }))

    job.commit()

except Exception as e:
    logger.error(json.dumps({
        "event": "JOB_FAILURE",
        "job_name": args["JOB_NAME"],
        "error": str(e),
        "traceback": traceback.format_exc()
    }))
    raise
